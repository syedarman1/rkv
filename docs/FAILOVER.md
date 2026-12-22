# Failover guide

rkv never switches leaders by itself. When the leader is gone, promote a
follower by hand. In these examples the leader is `db1` and the followers are
`db2` and `db3`, all on port 6380.

## Normal setup

```sh
rkv-server --addr 0.0.0.0:6380 --data-dir data                            # db1
rkv-server --addr 0.0.0.0:6380 --data-dir data --follower-of db1:6380     # db2, db3
```

There is no password or encryption, so only do this on a private network.

## When the leader fails

1. **Make sure the old leader is stopped, and stays stopped.** If it is only
   unreachable, clients may still be writing to it, and those writes will be
   thrown away in step 5. Turn off anything that restarts it automatically.

2. **Pick the follower that has the most.** On each one:

   ```sh
   redis-cli -h db2 INFO
   ```

   Wait for `leader_link:down`: by then the follower has applied everything it
   received. Then pick the one with the highest `last_seq`. The `history` lines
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

## What you can lose

Writes the old leader acknowledged but hadn't sent yet. On a healthy network
that is the last few milliseconds. If the old leader's disk is fine, restarting
it instead of failing over loses nothing (with `--fsync always` or `batch`).

## If a follower won't start as leader

"was in the middle of copying its leader's data" means that server was killed
during a full copy and has only part of the data. Promote a different one.
