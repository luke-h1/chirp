allow_k8s_contexts('kind-chirp')

config.define_string('stage', usage='data, auth, tweets or full')
STAGES = ['data', 'auth', 'tweets', 'full']
STAGE_RESOURCES = {
    'data': [
        'uncategorized',
        'postgres',
        'postgres-replica-init',
        'postgres-replica',
        'redis',
        'redis-cluster-init',
        'prometheus',
        'grafana',
        'redis-exporter',
        'postgres-exporter',
        'postgres-replica-exporter',
    ],
    'auth': ['users', 'auth', 'gateway'],
    'tweets': ['tweets'],
    'full': ['fanout-worker', 'timeline'],
}
SERVICES = {
    'users': {'port': 8082, 'deps': ['postgres', 'postgres-replica', 'redis-cluster-init']},
    'auth': {'port': 8081, 'deps': ['users']},
    'tweets': {'port': 8083, 'deps': ['postgres', 'postgres-replica', 'redis-cluster-init']},
    'timeline': {'port': 8084, 'deps': ['tweets', 'users']},
    'fanout-worker': {'port': 8085, 'deps': ['users', 'redis-cluster-init']},
    'gateway': {'port': 8080, 'deps': ['auth', 'users', 'tweets', 'timeline']},
}

stage = config.parse().get('stage', 'full')
if stage not in STAGES:
    fail('unknown stage %r: use one of %s' % (stage, ', '.join(STAGES)))

watch_file('deploy/k8s')
present = [n for n in SERVICES if os.path.exists('deploy/k8s/%s.yaml' % n)]
enabled = []
for s in STAGES[:STAGES.index(stage) + 1]:
    enabled += [r for r in STAGE_RESOURCES[s] if r not in SERVICES or r in present]
config.set_enabled_resources(enabled)

if not os.path.exists('.env'):
    fail('.env is missing: run `make env` first')

watch_file('.env')
k8s_yaml(local('kubectl create secret generic chirp-env -n chirp --from-env-file=.env --dry-run=client -o yaml', quiet=True))
k8s_yaml([
    'deploy/k8s/namespace.yaml',
    'deploy/k8s/postgres.yaml',
    'deploy/k8s/redis.yaml',
    'deploy/k8s/monitoring.yaml',
])
k8s_resource('postgres', port_forwards='5432:5432', labels=['data'])
k8s_resource('postgres-replica-init', resource_deps=['postgres'], labels=['data'])
k8s_resource('postgres-replica', port_forwards='5433:5432', resource_deps=['postgres-replica-init'], labels=['data'])
k8s_resource('redis', labels=['data'])
k8s_resource('redis-cluster-init', resource_deps=['redis'], labels=['data'])
k8s_resource('prometheus', port_forwards='9090:9090', labels=['monitoring'])
k8s_resource('grafana', port_forwards='3000:3000', resource_deps=['prometheus'], labels=['monitoring'])
k8s_resource('redis-exporter', resource_deps=['redis-cluster-init'], labels=['monitoring'])
k8s_resource('postgres-exporter', resource_deps=['postgres'], labels=['monitoring'])
k8s_resource('postgres-replica-exporter', resource_deps=['postgres-replica'], labels=['monitoring'])

for name in present:
    cfg = SERVICES[name]
    k8s_yaml('deploy/k8s/%s.yaml' % name)
    docker_build(
        'chirp-' + name,
        '.',
        dockerfile='Dockerfile.dev',
        build_args={'SERVICE': name},
        only=[p for p in ['go.work', 'pkg', 'services', 'tools', '.air.toml'] if os.path.exists(p)],
        live_update=[
            sync('pkg', '/src/pkg'),
            sync('services', '/src/services'),
        ],
    )
    k8s_resource(name, port_forwards='%d:8080' % cfg['port'], resource_deps=[d for d in cfg['deps'] if d in enabled], labels=['services'])
