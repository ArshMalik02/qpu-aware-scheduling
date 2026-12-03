# cluster/: local Slurm cluster with a simulated `qpu` GRES

A pinned copy of [giovtorres/slurm-docker-cluster](https://github.com/giovtorres/slurm-docker-cluster)
with a count-only `qpu` generic resource on every CPU worker. **The QPU is simulated:** it's just a counter
in Slurm and has no quantum hardware or simulator behind it.

| | |
|---|---|
| Upstream | `giovtorres/slurm-docker-cluster` tag **3.0.2**, commit `9001503b42e7277c7ff45c08aeecdb6427474d68` (2026-10-18) |
| Slurm | **26.05.2** by default, pinned to match Week 0 (upstream 3.0.2 defaults to 26.05.5). Override with `SLURM_VERSION` in `.env`. |
| Nodes | `c1`, `c2` (dynamic registration, `slurmd -Z`), each `Gres=qpu:1` → 2 QPUs total |
| Upstream docs | [README.upstream.md](README.upstream.md), license in [LICENSE](LICENSE) (MIT) |

## One command

```bash
cd cluster
docker compose up -d --build     # first build compiles Slurm, ~10-20 min
./verify_qpu.sh                  # sinfo shows qpu:1 on c1,c2; 3-job contention test
```

`make up` / `make down` / `make clean` from upstream also work.

## Changes from upstream

Applied from [`experiments/week0/gres-qpu.patch`](../experiments/week0/gres-qpu.patch), plus packaging fixes:

1. `config/26.05/slurm.conf` (and `25.11`): `GresTypes=gpu` → `GresTypes=gpu,qpu`.
2. `docker-entrypoint.sh`: CPU workers register with `--conf "Feature=cpu Gres=qpu:1"`.
   No `NodeName=` lines and no `gres.conf` are needed for a count-only GRES.
3. **Stale-record fix** (DEVLOG 2026-10-26). `/etc/slurm` is a named volume, and Docker only seeds a
   named volume from the image when it first creates it, so after a rebuild the old slurm.conf
   wins. The Dockerfile now also keeps the baked config in `/etc/slurm.baked/`, and the slurmctld
   entrypoint copies it into `/etc/slurm` at startup. Workers wait for a healthy slurmctld, so they
   always register against the current `GresTypes`.
4. `docker-compose.yml`: fixed project name `qpu` (`name: ${COMPOSE_PROJECT_NAME:-qpu}`), and the
   workers' `COMPOSE_PROJECT_NAME` defaults to `qpu` too. The entrypoint names nodes `c<N>` by
   resolving `${COMPOSE_PROJECT_NAME}-cpu-worker-N`. Without a matching name it falls back to the
   container ID. The new name also keeps these volumes separate from an older checkout's `slurm_*` volumes.
5. `Dockerfile` (runtime stage): one layer installs `python3.12-pip` and the exact pins in
   [`requirements-jobs.txt`](requirements-jobs.txt) (qiskit 2.6.1, qiskit-aer 0.18.2, numpy 2.5.4,
   scipy 1.18.1) with `--only-binary=:all:`, so every node can run the simulated Aer jobs in
   [`../jobs/`](../jobs/). A missing wheel fails the build instead of compiling Aer from source.
   [`constraints-jobs.txt`](constraints-jobs.txt) (a `pip freeze` of the image) is passed with `-c`, so
   transitive dependencies are pinned too.
6. `docker-compose.yml`: a `feed` service (profile `reactive`) runs the simulated calibration feed
   from [`../feed/`](../feed/) on the same image, reachable as `http://feed:8787` inside the cluster.
   A plain `docker compose up` doesn't start it; `make baseline-reactive` does
   (see [`../policy/README.md`](../policy/README.md)).

If nodes still show `qpu:0`:

```bash
docker exec slurmctld scontrol delete nodename=c1,c2
docker compose restart cpu-worker
```

If `up` fails with `The container name "/mysql" is already in use`: upstream sets fixed
`container_name`s (`mysql`, `slurmdbd`, `slurmctld`, `slurmrestd`) that the project name doesn't change,
so another slurm-docker-cluster checkout on the same machine still holds them. That checkout also uses
host ports 3022 and 6820. Stop it first. Neither command deletes volumes:

```bash
docker compose down                                  # run in the other checkout
docker rm -f mysql slurmdbd slurmctld slurmrestd     # or, if that checkout is gone
```

## Slurm 26.11 + HRES (optional; the default stays 26.05.2)

A second build, Slurm **26.11.0**, where the vendor HRES plugin holds QPU jobs while the simulated feed says a QPU is down. **Simulated:** the QPUs are the feed's, and no QRMI backend or real QPU is involved.

```bash
cd cluster
docker compose --profile reactive down                                     # stop the 26.05.2 cluster (keep its volumes: no -v)
docker compose --env-file .env.26.11 --profile reactive up -d --build      # image slurm-docker-cluster:26.11.0
./hres_smoke.sh                                                            # qpu0 up -> run; down -> HRESDisabled; up -> run
```

[`.env.26.11`](.env.26.11) sets `SLURM_VERSION=26.11.0` and `COMPOSE_PROJECT_NAME=qpu2611`:
- **Separate state:** the 26.11 cluster gets its own image tag and fresh volumes (`qpu2611_*`), so it never reads or upgrades the 26.05.2 state (`qpu_*`). slurmdbd 26.11 rewrites the accounting tables on first start; here it starts on an empty database.
- **One cluster at a time:** container names are fixed, so only one of the two can run.
- **Back to the default:** `docker compose --env-file .env.26.11 --profile reactive down`, then the usual commands with no `--env-file`.
- **Feed settings:** the file also sets the feed to seed 2 at speed 1, so qpu0 and qpu1 stay online unless the smoke test forces them down.

**What the 26.11 image adds** (only when `SLURM_VERSION` is 26.11.x; files in [`config/26.11/`](config/26.11/), sources in [`config/26.11/hres/SOURCE.md`](config/26.11/hres/SOURCE.md)):

| File | Purpose |
|---|---|
| `/etc/slurm/qrmi_hres.lua` | The vendor `hres/lua` plugin from `qrmi-community/slurm-hres-plugins`, **unmodified** |
| `/etc/slurm/resources.yaml` | HRES resources `qpu0` (one layer on c1) and `qpu1` (one layer on c2), maintenance every 10 s, `user_credentials: off` |
| `/etc/slurm/qrmi_config.json` | QRMI-format definitions: type `qpu-aware-feed`, `QPU_FEED_URL=http://feed:8787`, `QPU_FEED_QPU=qpu0`/`qpu1` |
| `/usr/share/lua/5.4/qrmi.lua` | **The shim:** a stand-in for the `qrmi` Lua module the plugin `require`s |
| `config/26.11/slurm.conf` | 26.05's config plus static `NodeName=c1`, `c2` (below) |

**The shim.** `qrmi_hres.lua` reaches a backend only through `require("qrmi")`, normally a C binding over the Rust `libqrmi`.
- **What it is:** `qrmi.lua` is a pure-Lua module with the same name and the calls the plugin makes: `load_config`, `resource_def`, `new_from_config`, `status`, `acquire`, `release`, `detach` and `free`.
- **`status()`:** reads `GET http://feed:8787/qpus/<id>/state`, which already returns QRMI's `ResourceStatus` fields (`status`, `status_reason`, `healthy`, `busy`, `capacity`).
- **`acquire()` / `release()`:** there is nothing to reserve, so `acquire()` returns a label and `release()` succeeds.
- **No HTTP or JSON in Lua:** the shim calls `python3 -I` for both, the same way the plugin itself shells out.
- **Effect:** the plugin's own rule then applies unchanged. While the feed reports a QPU as not `online`, or as `healthy: false`, the plugin disables that QPU's layer, and jobs requesting it pend with reason `HRESDisabled`.

**Marking a QPU down.** The feed has a test-only override:

```bash
docker exec slurmctld python3 -c 'import urllib.request as u; u.urlopen(u.Request("http://feed:8787/qpus/qpu0/override", data=b"{\"status\": \"paused\"}", method="PUT"))'
docker exec slurmctld python3 -c 'import urllib.request as u; u.urlopen(u.Request("http://feed:8787/qpus/qpu0/override", method="DELETE"))'
```

Without an override the feed's output is unchanged.

The override endpoint has no authentication: anyone who can reach the feed can change a QPU's reported state. It is for tests on this private Docker network only; don't expose the feed's port.

**Requesting a QPU through HRES:** `sbatch --resources=qpu0:1 ...`. HRES state appears in `scontrol show license` (`DisableLayer=true` while the QPU is down). 26.11.0 has no `scontrol show hres`.

**Differences from the 26.05.2 cluster:**
- **Static nodes.** HRES resolves each layer's node list when slurmctld starts, before dynamic (`slurmd -Z`) nodes have registered. With dynamic nodes, slurmctld exits with `fatal: _foreach_license_set_hres: HRES=qpu0 layer=qpu0_c1 can't set node_bitmap for nodes=c1`.
  - So the 26.11 `slurm.conf` declares `NodeName=c1`/`c2`, each with `NodeAddr=qpu2611-cpu-worker-N`.
  - The worker entrypoint starts `slurmd -N c<N>` without `-Z` when `slurm.conf` declares its name. The 26.05.2 config has no `NodeName` lines, so it registers dynamically as before.
- **MariaDB setting.** slurmdbd 26.11.0 logs an error while MariaDB's `innodb_snapshot_isolation` is ON (the MariaDB 12 default), so `.env.26.11` sets it OFF through `MARIADB_INNODB_SNAPSHOT_ISOLATION`. The default cluster keeps ON, as before.
- **No TaskProlog.** The plugin's TaskProlog exports QRMI environment variables into jobs, which these simulated jobs don't need, so it isn't installed.
- **Builds the same way.** Slurm is built from the `slurm-26.11.0.tar.bz2` release by this Dockerfile (the plugin's own cluster uses git tag `slurm-26-11-0-1`, the same release).

## spank-plugins demo (Step 1-alt, not adopted)

`qiskit-community/spank-plugins` `demo/qrmi/slurm-docker-cluster/` targets slurm-docker-cluster
**0.9.0** (Slurm 25.05.3, static `NodeName` lines, six containers including a login node). Its
`file.patch` rewrites that older layout, so it won't apply to this 3.0.2 copy. See DEVLOG 2026-11-02.
