package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"time"

	"github.com/luke-h1/chirp/pkg/authjwt"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/pkg/snowflake"
	"golang.org/x/sync/errgroup"
)

const password = "password123"

type config struct {
	authURL, usersURL, tweetsURL string
	users, celebs, tweets, likes int
	maxFollowers                 int
	concurrency                  int
	seed                         uint64
	out                          string
}

type user struct {
	ID     snowflake.ID
	Handle string
	Cohort string
}

type seeder struct {
	cfg  config
	http *http.Client
	rng  *rand.Rand
	log  *slog.Logger
}

func main() {
	var c config
	flag.StringVar(&c.authURL, "auth", "http://localhost:8081", "auth service URL")
	flag.StringVar(&c.usersURL, "users-url", "http://localhost:8082", "users service URL")
	flag.StringVar(&c.tweetsURL, "tweets-url", "http://localhost:8083", "tweets service URL")
	flag.IntVar(&c.users, "users", 1000, "number of users")
	flag.IntVar(&c.celebs, "celebs", 5, "number of celebrity accounts")
	flag.IntVar(&c.tweets, "tweets", 50_000, "number of tweets")
	flag.IntVar(&c.likes, "likes", 20_000, "number of likes")
	flag.IntVar(&c.maxFollowers, "max-followers", 150, "follower cap for non-celebrities, below CELEBRITY_THRESHOLD")
	flag.IntVar(&c.concurrency, "concurrency", 32, "parallel requests")
	flag.Uint64Var(&c.seed, "seed", 42, "random seed")
	flag.StringVar(&c.out, "out", "load-test/users.json", "handles for the load test")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)

	s := &seeder{
		cfg:  c,
		http: &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: c.concurrency}},
		rng:  rand.New(rand.NewPCG(c.seed, c.seed)), //nolint:gosec // reproducible test data, not a secret
		log:  log,
	}
	err := s.run(ctx)
	stop()
	if err != nil {
		log.Error("seed failed", "err", err)
		os.Exit(1)
	}
}

func (s *seeder) run(ctx context.Context) error {
	start := time.Now()
	users, err := s.signup(ctx)
	if err != nil {
		return fmt.Errorf("signup: %w", err)
	}
	follows := s.graph(users)
	if err := s.follow(ctx, users, follows); err != nil {
		return fmt.Errorf("follow: %w", err)
	}
	ids, err := s.post(ctx, users)
	if err != nil {
		return fmt.Errorf("tweets: %w", err)
	}
	if err := s.like(ctx, users, ids); err != nil {
		return fmt.Errorf("likes: %w", err)
	}
	if err := s.writeHandles(users); err != nil {
		return err
	}
	s.log.Info("seed done", "users", len(users), "follows", len(follows), "tweets", len(ids), "took", time.Since(start).Round(time.Second).String())
	return nil
}

func (s *seeder) signup(ctx context.Context) ([]user, error) {
	users := make([]user, s.cfg.users)
	for i := range users {
		switch {
		case i < s.cfg.celebs:
			users[i] = user{Handle: fmt.Sprintf("celeb_%d", i), Cohort: "celeb"}
		case i%5 == 0:
			users[i] = user{Handle: fmt.Sprintf("user_%04d", i), Cohort: "no_celebs"}
		case i%5 == 1:
			users[i] = user{Handle: fmt.Sprintf("user_%04d", i), Cohort: "all_celebs"}
		default:
			users[i] = user{Handle: fmt.Sprintf("user_%04d", i), Cohort: "some_celebs"}
		}
	}
	err := s.parallel(ctx, "signup", len(users), func(ctx context.Context, i int) error {
		body := map[string]string{"handle": users[i].Handle, "password": password}
		var out struct {
			UserID snowflake.ID `json:"user_id"`
		}
		err := httpx.DoJSON(ctx, s.http, http.MethodPost, s.cfg.authURL+"/v1/signup", body, &out)
		if se, ok := errors.AsType[*httpx.StatusError](err); ok && se.Status == http.StatusConflict {
			err = httpx.DoJSON(ctx, s.http, http.MethodPost, s.cfg.authURL+"/v1/login", body, &out)
		}
		users[i].ID = out.UserID
		return err
	})
	return users, err
}

type edge struct{ from, to int }

// graph builds a skewed follow graph: low indexes are popular, and non-celebrities stay under maxFollowers
// so that only the celebrity accounts cross CELEBRITY_THRESHOLD.
func (s *seeder) graph(users []user) []edge {
	n, celebs := len(users), s.cfg.celebs
	inDegree := make([]int, n)
	var edges []edge
	for i := celebs; i < n; i++ {
		for c := range celebs {
			follow := users[i].Cohort == "all_celebs" || (users[i].Cohort == "some_celebs" && s.rng.Float64() < 0.6)
			if follow {
				edges = append(edges, edge{i, c})
				inDegree[c]++
			}
		}
		want := 10 + s.rng.IntN(50)
		seen := map[int]bool{i: true}
		for tries := 0; len(seen)-1 < want && tries < want*10; tries++ {
			j := celebs + int(math.Pow(s.rng.Float64(), 2.5)*float64(n-celebs))
			if seen[j] || inDegree[j] >= s.cfg.maxFollowers {
				continue
			}
			seen[j] = true
			edges = append(edges, edge{i, j})
			inDegree[j]++
		}
	}
	return edges
}

func (s *seeder) follow(ctx context.Context, users []user, edges []edge) error {
	return s.parallel(ctx, "follow", len(edges), func(ctx context.Context, i int) error {
		e := edges[i]
		return s.as(ctx, users[e.from].ID, http.MethodPost, s.cfg.usersURL+"/v1/users/"+users[e.to].ID.String()+"/follow", nil, nil)
	})
}

var words = strings.Fields(`the a go redis kafka timeline fan out write read cache snowflake id shard latency
	tail p99 queue stream consumer group postgres index cursor page deploy rollback coffee monday ship it
	bug fix test flaky green red lgtm nit refactor yak shave hot path cold start backpressure retry`)

func (s *seeder) post(ctx context.Context, users []user) ([]snowflake.ID, error) {
	authors := make([]int, s.cfg.tweets)
	celebShare := s.cfg.tweets / 25
	weights := make([]float64, len(users))
	var total float64
	for i := s.cfg.celebs; i < len(users); i++ {
		weights[i] = s.rng.ExpFloat64()
		total += weights[i]
	}
	for t := range authors {
		if t < celebShare {
			authors[t] = t % s.cfg.celebs
			continue
		}
		r := s.rng.Float64() * total
		i := s.cfg.celebs
		for ; i < len(users)-1 && r > weights[i]; i++ {
			r -= weights[i]
		}
		authors[t] = i
	}
	s.rng.Shuffle(len(authors), func(i, j int) { authors[i], authors[j] = authors[j], authors[i] })
	texts := make([]string, len(authors))
	for i := range texts {
		n := 4 + s.rng.IntN(16)
		parts := make([]string, n)
		for j := range parts {
			parts[j] = words[s.rng.IntN(len(words))]
		}
		texts[i] = strings.Join(parts, " ")
	}

	ids := make([]snowflake.ID, len(authors))
	err := s.parallel(ctx, "tweet", len(authors), func(ctx context.Context, i int) error {
		var out struct {
			ID snowflake.ID `json:"id"`
		}
		err := s.as(ctx, users[authors[i]].ID, http.MethodPost, s.cfg.tweetsURL+"/v1/tweets", map[string]string{"text": texts[i]}, &out)
		ids[i] = out.ID
		return err
	})
	return ids, err
}

func (s *seeder) like(ctx context.Context, users []user, tweets []snowflake.ID) error {
	type pair struct {
		user  snowflake.ID
		tweet snowflake.ID
	}
	likes := make([]pair, s.cfg.likes)
	for i := range likes {
		likes[i] = pair{users[s.rng.IntN(len(users))].ID, tweets[s.rng.IntN(len(tweets))]}
	}
	return s.parallel(ctx, "like", len(likes), func(ctx context.Context, i int) error {
		return s.as(ctx, likes[i].user, http.MethodPost, s.cfg.tweetsURL+"/v1/tweets/"+likes[i].tweet.String()+"/like", nil, nil)
	})
}

func (s *seeder) writeHandles(users []user) error {
	out := map[string]any{"password": password}
	for _, u := range users {
		list, _ := out[u.Cohort].([]string)
		out[u.Cohort] = append(list, u.Handle)
	}
	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.cfg.out, b, 0o600)
}

// as calls a service directly with the identity header that the gateway would set.
func (s *seeder) as(ctx context.Context, userID snowflake.ID, method, url string, in, out any) error {
	ctx = authjwt.WithPrincipal(ctx, authjwt.Principal{UserID: userID})
	c := &http.Client{Timeout: s.http.Timeout, Transport: identity{next: s.http.Transport}}
	return httpx.DoJSON(ctx, c, method, url, in, out)
}

type identity struct{ next http.RoundTripper }

func (t identity) RoundTrip(r *http.Request) (*http.Response, error) {
	p, _ := authjwt.PrincipalFrom(r.Context())
	r = r.Clone(r.Context())
	r.Header.Set(authjwt.HeaderUserID, p.UserID.String())
	return t.next.RoundTrip(r)
}

func (s *seeder) parallel(ctx context.Context, name string, n int, fn func(context.Context, int) error) error {
	start := time.Now()
	var done atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.cfg.concurrency)
	step := max(n/10, 1)
	for i := range n {
		g.Go(func() error {
			if err := fn(gctx, i); err != nil {
				return fmt.Errorf("%s %d: %w", name, i, err)
			}
			if d := done.Add(1); d%int64(step) == 0 {
				s.log.Info(name, "done", d, "of", n)
			}
			return nil
		})
	}
	err := g.Wait()
	s.log.Info(name+" finished", "count", n, "took", time.Since(start).Round(time.Millisecond).String(), "per_sec", int(float64(n)/time.Since(start).Seconds()))
	return err
}
