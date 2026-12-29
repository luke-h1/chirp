import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import { SharedArray } from 'k6/data';
import type { Options } from 'k6/options';

interface Seed {
  password: string;
  celeb: string[];
  no_celebs: string[];
  some_celebs: string[];
  all_celebs: string[];
}

interface Targets {
  service_targets: {
    home_timeline_p95_ms: number;
    home_timeline_p99_ms: number;
    other_reads_p95_ms: number;
    writes_p95_ms: number;
    max_5xx_rate: number;
  };
  baseline_mix: {
    home_timeline: number;
    user_timeline: number;
    get_tweet: number;
    like: number;
    follow: number;
    create_tweet: number;
    login: number;
  };
  local_load: {
    start_rps: number;
    step_rps: number;
    max_rps: number;
    step_duration: string;
  };
}

interface Session {
  handle: string;
  user_id: string;
  token: string;
}

interface SetupData {
  sessions: Session[];
  celeb_sessions: Session[];
  cold_sessions: Session[];
  tweet_ids: string[];
  user_ids: string[];
}

http.setResponseCallback(http.expectedStatuses(200, 201, 204, 404, 429));

const BASE = __ENV.BASE || 'http://localhost:8080';
const RATE = Number(__ENV.RATE || 0);
const seed = JSON.parse(open('./users.json')) as Seed;
const targets = JSON.parse(open('./targets.json')) as Targets;

const handles = new SharedArray('handles', () => [
  ...seed.no_celebs,
  ...seed.some_celebs,
  ...seed.all_celebs,
]);

const homeTrend = new Trend('home_timeline', true);
const homeCelebTrend = new Trend('home_timeline_celebrity', true);
const homeColdTrend = new Trend('home_timeline_cold', true);
const userTrend = new Trend('user_timeline', true);
const tweetTrend = new Trend('get_tweet', true);
const likeTrend = new Trend('like', true);
const followTrend = new Trend('follow', true);
const createTrend = new Trend('create_tweet', true);
const loginTrend = new Trend('login', true);
const rateLimited = new Counter('rate_limited');
const serverErrors = new Counter('server_errors');

const load = targets.local_load;
const mixRate = RATE > 0 ? RATE : load.start_rps;

export const options: Options = {
  scenarios: {
    mix: {
      executor: 'constant-arrival-rate',
      rate: mixRate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: Number(__ENV.VUS || 80),
      maxVUs: Number(__ENV.MAX_VUS || 250),
      exec: 'mix',
    },
    celebrity_home: {
      executor: 'constant-arrival-rate',
      rate: Math.max(1, Math.round(mixRate * 0.1)),
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 10,
      maxVUs: 40,
      exec: 'celebrityHome',
    },
    cold_home: {
      executor: 'constant-arrival-rate',
      rate: Math.max(1, Math.round(mixRate * 0.05)),
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 8,
      maxVUs: 30,
      exec: 'coldHome',
    },
  },
  thresholds: {
    http_req_failed: [`rate<${targets.service_targets.max_5xx_rate}`],
    home_timeline: [
      `p(95)<${targets.service_targets.home_timeline_p95_ms}`,
      `p(99)<${targets.service_targets.home_timeline_p99_ms}`,
    ],
    user_timeline: [`p(95)<${targets.service_targets.other_reads_p95_ms}`],
    get_tweet: [`p(95)<${targets.service_targets.other_reads_p95_ms}`],
    like: [`p(95)<${targets.service_targets.writes_p95_ms}`],
    follow: [`p(95)<${targets.service_targets.writes_p95_ms}`],
    create_tweet: [`p(95)<${targets.service_targets.writes_p95_ms}`],
  },
};

function responseBody(body: string | ArrayBuffer | null): string {
  if (body === null) {
    return '';
  }

  if (typeof body === 'string') {
    return body;
  }

  return '[binary]';
}

function login(handle: string): Session {
  for (let i = 0; i < 12; i++) {
    const res = http.post(
      `${BASE}/v1/auth/login`,
      JSON.stringify({ handle, password: seed.password }),
      {
        headers: { 'Content-Type': 'application/json' },
        responseCallback: http.expectedStatuses(200, 429),
        tags: { name: 'login' },
      },
    );
    if (res.status === 200) {
      const token = res.json('access_token');
      const userID = res.json('user_id');
      if (typeof token !== 'string' || typeof userID !== 'string') {
        throw new TypeError(`login ${handle}: missing token or user_id`);
      }

      return { handle, user_id: userID, token };
    }

    if (res.status !== 429) {
      throw new Error(
        `login ${handle}: ${res.status} ${responseBody(res.body)}`,
      );
    }

    sleep(Number(res.headers['Retry-After'] || 1));
  }

  throw new Error(`login ${handle}: still rate limited`);
}

function authHeaders(token: string): { Authorization: string } {
  return { Authorization: `Bearer ${token}` };
}

function record(
  res: http.RefinedResponse<'text'>,
  trend: Trend,
  ok: number[],
): void {
  trend.add(res.timings.duration);
  if (res.status === 429) {
    rateLimited.add(1);
  }

  if (res.status >= 500) {
    serverErrors.add(1);
  }

  check(res, {
    'status ok': r => ok.includes(r.status) || r.status === 429,
  });
}

function pick<T>(items: T[]): T {
  const item = items[Math.floor(Math.random() * items.length)];
  if (item === undefined) {
    throw new Error('cannot pick from empty list');
  }

  return item;
}

function tweetIDsFrom(raw: string | ArrayBuffer | null): string[] {
  if (typeof raw !== 'string' || raw === '') {
    return [];
  }

  const parsed: unknown = JSON.parse(raw);
  if (parsed === null || typeof parsed !== 'object' || !('tweets' in parsed)) {
    return [];
  }

  const tweets: unknown = parsed.tweets;
  if (!Array.isArray(tweets)) {
    return [];
  }

  const ids: string[] = [];
  for (const tweet of tweets) {
    if (tweet === null || typeof tweet !== 'object' || !('id' in tweet)) {
      continue;
    }

    const id: unknown = Reflect.get(tweet, 'id');
    if (typeof id === 'string') {
      ids.push(id);
    }
  }

  return ids;
}

export function setup(): SetupData {
  const poolSize = Math.min(200, handles.length);
  const sessions: Session[] = [];
  for (let i = 0; i < poolSize; i++) {
    const handle = handles[i];
    if (handle === undefined) {
      throw new Error('missing seed handle');
    }

    sessions.push(login(handle));
  }

  const celeb_sessions = seed.all_celebs.slice(0, 40).map(login);
  const cold_sessions = seed.no_celebs.slice(0, 40).map(login);

  const tweet_ids: string[] = [];
  const first = sessions[0];
  if (first !== undefined) {
    const home = http.get(`${BASE}/v1/timeline/home?limit=20`, {
      headers: authHeaders(first.token),
    });
    if (home.status === 200) {
      tweet_ids.push(...tweetIDsFrom(home.body));
    }
  }

  return {
    sessions,
    celeb_sessions,
    cold_sessions,
    tweet_ids,
    user_ids: sessions.map(s => s.user_id),
  };
}

function readHome(session: Session, trend: Trend): string[] {
  const res = http.get(`${BASE}/v1/timeline/home?limit=20`, {
    headers: authHeaders(session.token),
    tags: { name: 'home_timeline' },
  });
  record(res, trend, [200]);

  if (res.status !== 200) {
    return [];
  }

  return tweetIDsFrom(res.body);
}

export function mix(data: SetupData): void {
  const session = pick(data.sessions);
  const roll = Math.random();
  const weights = targets.baseline_mix;
  let edge = weights.home_timeline;
  if (roll < edge) {
    readHome(session, homeTrend);
    return;
  }

  edge += weights.user_timeline;
  if (roll < edge) {
    const author = pick(data.user_ids);
    const res = http.get(`${BASE}/v1/timeline/users/${author}?limit=20`, {
      headers: authHeaders(session.token),
      tags: { name: 'user_timeline' },
    });
    record(res, userTrend, [200]);
    return;
  }

  edge += weights.get_tweet;
  if (roll < edge) {
    const ids =
      data.tweet_ids.length > 0 ? data.tweet_ids : readHome(session, homeTrend);
    if (ids.length === 0) {
      return;
    }

    const res = http.get(`${BASE}/v1/tweets/${pick(ids)}`, {
      headers: authHeaders(session.token),
      tags: { name: 'get_tweet' },
    });
    record(res, tweetTrend, [200, 404]);
    return;
  }

  edge += weights.like;
  if (roll < edge) {
    const ids =
      data.tweet_ids.length > 0 ? data.tweet_ids : readHome(session, homeTrend);
    if (ids.length === 0) {
      return;
    }

    const res = http.post(`${BASE}/v1/tweets/${pick(ids)}/like`, null, {
      headers: authHeaders(session.token),
      tags: { name: 'like' },
    });
    record(res, likeTrend, [204]);
    return;
  }

  edge += weights.follow;
  if (roll < edge) {
    let target = pick(data.user_ids);
    for (let i = 0; i < 5 && target === session.user_id; i++) {
      target = pick(data.user_ids);
    }

    if (target === session.user_id) {
      return;
    }

    const res = http.post(`${BASE}/v1/users/${target}/follow`, null, {
      headers: authHeaders(session.token),
      tags: { name: 'follow' },
    });
    record(res, followTrend, [204]);
    return;
  }

  edge += weights.create_tweet;
  if (roll < edge) {
    const res = http.post(
      `${BASE}/v1/tweets`,
      JSON.stringify({ text: `load ${session.handle} ${Date.now()}` }),
      {
        headers: {
          ...authHeaders(session.token),
          'Content-Type': 'application/json',
        },
        tags: { name: 'create_tweet' },
      },
    );
    record(res, createTrend, [201]);
    return;
  }

  const res = http.post(
    `${BASE}/v1/auth/login`,
    JSON.stringify({ handle: session.handle, password: seed.password }),
    {
      headers: { 'Content-Type': 'application/json' },
      responseCallback: http.expectedStatuses(200, 429),
      tags: { name: 'login' },
    },
  );
  record(res, loginTrend, [200]);
}

export function celebrityHome(data: SetupData): void {
  readHome(pick(data.celeb_sessions), homeCelebTrend);
}

export function coldHome(data: SetupData): void {
  readHome(pick(data.cold_sessions), homeColdTrend);
}
