# Failover guide

rkv never switches leaders by itself. When the leader is gone, promote a
follower (make it the new leader) by hand. That is a failover. In these examples
the leader is `db1` and the followers are `db2` and `db3`, all on port 6380.

## Normal setup

```sh
rkv-server --addr 0.0.0.0:6380 --data-dir data                            # db1
rkv-server --addr 0.0.0.0:6380 --data-dir data --follower-of db1:6380     # db2, db3
```

There is no password or encryption, so only do this on a private network. Each server
logs a warning about that when it starts, because `0.0.0.0` lets other machines connect.

## When the leader fails

1. **Make sure the old leader is stopped, and stays stopped.** If it is only
   unreachable, clients may still be writing to it, and those writes will be
   thrown away in step 5. Turn off anything that restarts it automatically.

2. **Pick the follower that has the most.** On each one:

   ```sh
   redis-cli -h db2 INFO
   ```

   Wait for `leader_link:down`: by then the follower has applied everything it
   received. Leave out any with `copying:yes`: they have only part of the data.
   Then pick the one with the highest `last_seq`. The `history` lines
   must be the same on all of them; a follower with a different one was not
   up to date with this leader.

3. **Promote it.** Stop it and start it again without `--follower-of`:

   ```sh
   rkv-server --addr 0.0.0.0:6380 --data-dir data                         # db2
   ```

   `INFO` now says `role:leader` and shows a new `history`.

4. **Point the clients and the other followers at it.** Restart each follower
   with the new address. They take a full copy.

   ```sh
   rkv-server --addr 0.0.0.0:6380 --data-dir data --follower-of db2:6380  # db3
   ```

5. **Bring the old leader back as a follower,** with the same command. It takes a
   full copy, which **deletes any writes only it had**. To keep them for a
   closer look, copy its data directory first.

## With the Docker cluster

`docker-compose.failover.yml` does steps 3 to 5 for `db1` failing and `db2` taking over:

```sh
docker compose stop db1
docker compose exec db2 redis-cli -p 6380 INFO      # wait for leader_link:down
docker compose -f docker-compose.yml -f docker-compose.failover.yml up -d --wait
```

From then on, keep using both files. A plain `docker compose up` would make `db1` the
leader again without checking that it has everything.

## What you can lose

Writes the old leader acknowledged (told a client "OK") but hadn't sent to a
follower yet. On a healthy network that is the last few milliseconds. If the old
leader's disk is fine, restarting it instead of failing over loses nothing (with
`--fsync always` or `batch`).

## If a follower won't start as leader

"was in the middle of copying its leader's data" means that server had not finished
a full copy, or the writes made during it, so it has only part of the data. Promote
a different one.
