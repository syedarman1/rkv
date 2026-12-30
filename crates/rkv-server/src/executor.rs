//! Which thread runs commands.

use std::sync::Arc;
use std::thread;

use rkv_core::Engine;
use tokio::sync::{mpsc, oneshot};

use crate::command::Command;
use crate::resp::Frame;

/// The requests one connection has sent so far without waiting for replies.
/// `Err` holds the error reply for a request that isn't a valid command.
pub type Requests = Vec<Result<Command, Frame>>;

/// The replies, and the last sequence number written, if any.
pub type Replies = (Vec<Frame>, Option<u64>);

#[derive(Clone)]
pub enum Executor {
    /// Each connection runs its own commands. The engine's locks sort out who
    /// goes first.
    Direct(Arc<Engine>),
    /// Connections send their commands to one thread that runs them all, as
    /// in Redis. Only for comparing the designs (RESULTS.md, M4). It still
    /// takes the engine's locks, but nobody else is competing for them.
    SingleWriter {
        engine: Arc<Engine>,
        queue: mpsc::UnboundedSender<(Requests, oneshot::Sender<Replies>)>,
    },
}

impl Executor {
    /// Start the thread. It ends when the last clone of the executor is gone.
    pub fn single_writer(engine: Arc<Engine>) -> Executor {
        let (queue, mut requests) =
            mpsc::unbounded_channel::<(Requests, oneshot::Sender<Replies>)>();
        let db = Arc::clone(&engine);
        thread::spawn(move || {
            while let Some((batch, reply)) = requests.blocking_recv() {
                // An error here means the connection has gone away.
                let _ = reply.send(run(&db, batch));
            }
        });
        Executor::SingleWriter { engine, queue }
    }

    pub fn engine(&self) -> &Arc<Engine> {
        match self {
            Executor::Direct(engine) | Executor::SingleWriter { engine, .. } => engine,
        }
    }

    /// Run a batch in order. `None` if the single-writer thread has died.
    pub async fn run(&self, batch: Requests) -> Option<Replies> {
        match self {
            Executor::Direct(engine) => Some(run(engine, batch)),
            Executor::SingleWriter { queue, .. } => {
                let (tx, rx) = oneshot::channel();
                queue.send((batch, tx)).ok()?;
                rx.await.ok()
            }
        }
    }
}

fn run(engine: &Engine, batch: Requests) -> Replies {
    let mut last_seq = None;
    let replies = batch
        .into_iter()
        .map(|request| {
            let (reply, seq) = match request {
                Ok(command) => command.execute(engine),
                Err(reply) => (reply, None),
            };
            // Sequence numbers only grow, so the last one in the batch covers
            // all the others.
            last_seq = seq.or(last_seq);
            reply
        })
        .collect();
    (replies, last_seq)
}
