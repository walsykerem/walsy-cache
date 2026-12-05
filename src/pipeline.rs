use std::sync::Arc;

use serde_json::Value;
use tokio::sync::{oneshot, Mutex};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::http::{Request, Requester};
use crate::walsy::WalsyOptions;

/// Commands queued for a single round trip.
pub struct Pipeline {
    client: Arc<dyn Requester>,
    options: WalsyOptions,
    commands: Vec<Cmd>,
    multi: bool,
}

impl Pipeline {
    pub fn new(client: Arc<dyn Requester>, options: WalsyOptions, multi: bool) -> Self {
        Self {
            client,
            options,
            commands: Vec::new(),
            multi,
        }
    }

    pub(crate) fn command_options(&self) -> crate::command::ExecOptions {
        self.options.exec_options()
    }

    pub fn push(&mut self, command: Cmd) -> &mut Self {
        self.commands.push(command);
        self
    }

    pub fn len(&self) -> usize {
        self.commands.len()
    }

    pub fn is_empty(&self) -> bool {
        self.commands.is_empty()
    }

    /// Runs the pipeline, returning the first error encountered.
    pub async fn exec(&self) -> Result<Vec<Value>, WalsyError> {
        if self.commands.is_empty() {
            return Err(WalsyError::message("Pipeline is empty"));
        }
        let started = std::time::Instant::now();
        let results = self.exec_keep_errors().await;
        for (index, result) in results.iter().enumerate() {
            if let Err(error) = result {
                return Err(WalsyError::message(format!(
                    "Command {} [ {} ] failed: {}",
                    index + 1,
                    self.commands[index].raw_name(),
                    error.text()
                )));
            }
        }
        if self.options.latency_logging {
            let elapsed = started.elapsed().as_secs_f64() * 1000.0;
            let name = if self.multi { "MULTI-EXEC" } else { "PIPELINE" };
            println!(
                "Latency for \u{1B}[38;2;19;185;39m{name}\u{1B}[0m: \u{1B}[38;2;0;255;255m{elapsed:.2} ms\u{1B}[0m"
            );
        }
        results.into_iter().collect()
    }

    /// Runs the pipeline, returning one result per command.
    pub async fn exec_keep_errors(&self) -> Vec<Result<Value, WalsyError>> {
        let every = |error: WalsyError| -> Vec<Result<Value, WalsyError>> {
            (0..self.commands.len())
                .map(|_| Err(error.clone()))
                .collect()
        };
        if self.commands.is_empty() {
            return vec![Err(WalsyError::message("Pipeline is empty"))];
        }
        let body = Value::Array(self.commands.iter().map(Cmd::body).collect());
        let path = if self.multi {
            vec!["multi-exec".to_owned()]
        } else {
            vec!["pipeline".to_owned()]
        };

        match self
            .client
            .request(Request {
                body,
                path: Some(path),
                headers: None,
                on_message: None,
                streaming: false,
                cancelled: None,
            })
            .await
        {
            Ok(response) => {
                if let Some(error) = response.error {
                    return every(WalsyError::message(error));
                }
                let Some(Value::Array(items)) = response.result else {
                    return every(WalsyError::message("Request did not return a result"));
                };
                self.commands
                    .iter()
                    .enumerate()
                    .map(|(index, command)| {
                        let item = items.get(index);
                        if let Some(error) = item
                            .and_then(|item| item.get("error"))
                            .and_then(Value::as_str)
                        {
                            // The caller-facing message keeps the raw server text;
                            // `exec` adds the command index and name.
                            return Err(WalsyError::message(error));
                        }
                        let result = item
                            .and_then(|item| item.get("result"))
                            .cloned()
                            .ok_or_else(|| {
                                WalsyError::message("Request did not return a result")
                            })?;
                        Ok(command.deserialize(result))
                    })
                    .collect()
            }
            Err(error) => every(error),
        }
    }
}

struct Job {
    command: Cmd,
    respond: oneshot::Sender<Result<Value, WalsyError>>,
}

#[derive(Default)]
struct State {
    read: Vec<Job>,
    write: Vec<Job>,
    flush_scheduled: bool,
}

/// Batches concurrent commands into shared read and write pipelines.
pub struct AutoPipeline {
    client: Arc<dyn Requester>,
    options: WalsyOptions,
    state: Mutex<State>,
}

fn claim_flush(state: &mut State) -> bool {
    let should_flush = !state.flush_scheduled;
    state.flush_scheduled = true;
    should_flush
}

impl AutoPipeline {
    pub fn new(client: Arc<dyn Requester>, options: WalsyOptions) -> Self {
        Self {
            client,
            options,
            state: Mutex::new(State::default()),
        }
    }

    pub async fn send(self: &Arc<Self>, command: Cmd, read: bool) -> Result<Value, WalsyError> {
        let (respond, result) = oneshot::channel();
        let spawn = {
            let mut state = self.state.lock().await;
            let queue = if read {
                &mut state.read
            } else {
                &mut state.write
            };
            queue.push(Job { command, respond });
            claim_flush(&mut state)
        };

        if spawn {
            let pipeline = self.clone();
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                tokio::task::yield_now().await;
                pipeline.flush().await;
            });
        }

        result
            .await
            .map_err(|_| WalsyError::message("Command failed: pipeline dropped"))?
    }

    async fn flush(self: Arc<Self>) {
        let (read_jobs, write_jobs) = {
            let mut state = self.state.lock().await;
            state.flush_scheduled = false;
            (
                std::mem::take(&mut state.read),
                std::mem::take(&mut state.write),
            )
        };

        let client = self.client.clone();
        let options = self.options;
        let run = |client: Arc<dyn Requester>, jobs: Vec<Job>| async move {
            if jobs.is_empty() {
                return;
            }
            let mut pipeline = Pipeline::new(client, options, false);
            for job in &jobs {
                pipeline.push(job.command.clone());
            }
            let results = pipeline.exec_keep_errors().await;
            for (job, result) in jobs.into_iter().zip(results) {
                // Prefixes every batched failure with this exact text.
                let result = result.map_err(|error| {
                    WalsyError::message(format!("Command failed: {}", error.text()))
                });
                let _ = job.respond.send(result);
            }
        };

        // Dispatches both pipelines in the same tick.
        tokio::join!(
            run(client.clone(), write_jobs),
            run(client.clone(), read_jobs)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    use async_trait::async_trait;
    use serde_json::{json, Value};
    use tokio::sync::Barrier;

    use crate::http::Response;

    struct BarrierRequester {
        barrier: Arc<Barrier>,
        bodies: Arc<StdMutex<Vec<String>>>,
    }

    #[async_trait]
    impl Requester for BarrierRequester {
        async fn request(&self, req: Request) -> Result<Response, WalsyError> {
            self.bodies.lock().unwrap().push(req.body.to_string());
            // Only concurrency lets both pipelines reach this barrier.
            self.barrier.wait().await;
            let count = req.body.as_array().map(Vec::len).unwrap_or(0);
            Ok(Response {
                result: Some(Value::Array(
                    (0..count).map(|_| json!({ "result": "OK" })).collect(),
                )),
                error: None,
            })
        }
    }

    #[test]
    fn flush_is_claimed_once_until_it_runs() {
        let mut state = State::default();
        assert!(claim_flush(&mut state));
        assert!(!claim_flush(&mut state));
        state.flush_scheduled = false;
        assert!(claim_flush(&mut state));
    }

    #[tokio::test]
    async fn flush_runs_read_and_write_pipelines_concurrently() {
        let barrier = Arc::new(Barrier::new(2));
        let bodies = Arc::new(StdMutex::new(Vec::new()));
        let requester: Arc<dyn Requester> = Arc::new(BarrierRequester {
            barrier: barrier.clone(),
            bodies: bodies.clone(),
        });
        let options = WalsyOptions::default();
        let auto = Arc::new(AutoPipeline::new(requester, options));

        let write = Cmd::new(
            vec![json!("SET"), json!("k"), json!("v")],
            options.exec_options(),
        );
        let read = Cmd::new(vec![json!("GET"), json!("k")], options.exec_options());

        let (written, read) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(auto.send(write, false), auto.send(read, true))
        })
        .await
        .expect("read and write pipelines must run concurrently");

        assert_eq!(written.unwrap(), json!("OK"));
        assert_eq!(read.unwrap(), json!("OK"));
        assert_eq!(bodies.lock().unwrap().len(), 2);
    }
}
