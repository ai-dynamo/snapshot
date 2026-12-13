// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! The agent's side of a relay's session socket, over an in-memory session with
//! blocking reads, as relay tests need it. Each request runs on its own thread, so
//! answers arrive in any order, and a failed session answers every read with ABORTED.
#![allow(dead_code, reason = "each test crate uses a different subset")]

/// A member rank, as in `group::Rank`, which integration tests cannot import.
type Rank = u32;
use cuinterpose_protocol::{self as protocol, MAX_MESSAGE_BYTES};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime};

/// The reason that a relay's `fail` ends the session with. The agent chooses it from the
/// attempt's state, which the fake does not track.
pub const FAILED: &str = "MemberFailed";

/// As the agent does, the fake refuses a field that no operation uses.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    op: String,
    id: u64,
    #[serde(default)]
    key: String,
    #[serde(default, with = "serde_bytes")]
    value: Option<Vec<u8>>,
    #[serde(default)]
    wait_ms: u64,
}

#[derive(Serialize)]
struct Response {
    id: u64,
    ok: bool,
    #[serde(with = "serde_bytes", skip_serializing_if = "Option::is_none")]
    value: Option<Vec<u8>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Default)]
struct Session {
    values: BTreeMap<String, Vec<u8>>,
    /// Every inserted key, in the order of its insertion.
    inserted: Vec<String>,
    /// The reason the session failed, once it has.
    failed: Option<String>,
    /// The rank that sent each `fail` request.
    fails: Vec<Rank>,
    /// The endings of two keys, if the fake holds the answer to a read of the first
    /// until it has answered the read of the second.
    answer_after: Option<(String, String)>,
    /// The key of every read that the fake has answered.
    answered: Vec<String>,
    /// The ending of keys whose inserts the fake stores but answers OUTCOME_UNKNOWN once
    /// the key is deleted.
    unconfirmed: Option<String>,
}

/// Clones serve the same session.
#[derive(Clone, Default)]
pub struct FakeAgent {
    session: Arc<(Mutex<Session>, Condvar)>,
}

impl FakeAgent {
    /// Serve the relay of `rank` and return the relay's end of its socket.
    pub fn attach(&self, rank: Rank) -> UnixStream {
        let (relay, agent) = UnixStream::pair().unwrap();
        let session = Arc::clone(&self.session);
        std::thread::spawn(move || {
            let writer = Arc::new(Mutex::new(agent.try_clone().unwrap()));
            while let Ok(Some(request)) = protocol::receive_session::<Request>(&agent) {
                let session = Arc::clone(&session);
                let writer = Arc::clone(&writer);
                std::thread::spawn(move || {
                    let read = (request.op == "get").then(|| request.key.clone());
                    let response = serve(&session, rank, request);
                    let (lock, changed) = &*session;
                    if let Some(key) = &read {
                        let state = lock.lock().unwrap();
                        let first = state.answer_after.as_ref().and_then(|(held, first)| {
                            Some(format!("{}{first}", key.strip_suffix(held.as_str())?))
                        });
                        if let Some(first) = first {
                            let answered = |state: &mut Session| state.answered.contains(&first);
                            drop(changed.wait_while(state, |state| !answered(state)).unwrap());
                        }
                    }
                    let _ = protocol::send_session(&writer.lock().unwrap(), &response);
                    if let Some(key) = read {
                        lock.lock().unwrap().answered.push(key);
                        changed.notify_all();
                    }
                });
            }
        });
        relay
    }

    /// Hold the answer to each read of a key that ends with `held` until the read of the
    /// same key with `first` in place of `held` is answered. The agent answers a relay's
    /// reads in any order, and this fixes one that differs from the order of the requests.
    pub fn answer_after(&self, held: &str, first: &str) {
        self.session.0.lock().unwrap().answer_after = Some((held.to_owned(), first.to_owned()));
    }

    /// Store each insert of a key that ends with `ending`, and answer it OUTCOME_UNKNOWN
    /// once the key is deleted, as the agent does when the answer to its write was lost
    /// and a reader deleted the key before the agent could read it back.
    pub fn unconfirm_inserts(&self, ending: &str) {
        self.session.0.lock().unwrap().unconfirmed = Some(ending.to_owned());
    }

    /// Insert `key`, for a test that plays the relay of another rank.
    pub fn insert(&self, key: &str, value: &[u8]) {
        self.request("insert", 0, key, Some(value.to_vec()));
    }

    /// Fail the session as the relay of `rank` does.
    pub fn fail(&self, rank: Rank) {
        self.request("fail", rank, "", None);
    }

    fn request(&self, op: &str, rank: Rank, key: &str, value: Option<Vec<u8>>) {
        let request = Request {
            op: op.to_owned(),
            id: 0,
            key: key.to_owned(),
            value,
            wait_ms: 0,
        };
        assert!(serve(&self.session, rank, request).ok, "{op} {key}");
    }

    /// Fail the session with DeadlineExceeded at `when`, as the coordinator does at the
    /// attempt's deadline.
    pub fn expire_at(&self, when: SystemTime) {
        let session = Arc::clone(&self.session);
        std::thread::spawn(move || {
            std::thread::sleep(when.duration_since(SystemTime::now()).unwrap_or_default());
            let (lock, changed) = &*session;
            let mut session = lock.lock().unwrap();
            session
                .failed
                .get_or_insert_with(|| "DeadlineExceeded".to_owned());
            changed.notify_all();
        });
    }

    /// The rank that sent each `fail` request so far.
    /// Wait until a relay has failed the session, and panic after `timeout`.
    pub fn wait_for_fail(&self, timeout: Duration) {
        let (lock, changed) = &*self.session;
        let session = lock.lock().unwrap();
        let (session, waited) = changed
            .wait_timeout_while(session, timeout, |session| session.fails.is_empty())
            .unwrap();
        drop(session);
        assert!(!waited.timed_out(), "no relay failed the session");
    }

    pub fn fails(&self) -> Vec<Rank> {
        self.session.0.lock().unwrap().fails.clone()
    }

    /// Every inserted key, in the order of its insertion, including deleted keys.
    pub fn inserted(&self) -> Vec<String> {
        self.session.0.lock().unwrap().inserted.clone()
    }

    /// The value of `key`, if it is in the session.
    pub fn value(&self, key: &str) -> Option<Vec<u8>> {
        self.session.0.lock().unwrap().values.get(key).cloned()
    }

    pub fn keys(&self) -> Vec<String> {
        self.session
            .0
            .lock()
            .unwrap()
            .values
            .keys()
            .cloned()
            .collect()
    }
}

fn serve(session: &(Mutex<Session>, Condvar), rank: Rank, request: Request) -> Response {
    let (lock, changed) = session;
    let mut session = lock.lock().unwrap();
    let answer =
        |result: Result<Option<Vec<u8>>, &'static str>, reason: Option<String>| match result {
            Ok(value) => Response {
                id: request.id,
                ok: true,
                value,
                code: None,
                reason: None,
            },
            Err(code) => Response {
                id: request.id,
                ok: false,
                value: None,
                code: Some(code),
                reason,
            },
        };
    if request.op == "fail" {
        session.fails.push(rank);
        if let Some(reason) = &session.failed {
            return answer(Err("ABORTED"), Some(reason.clone()));
        }
        session.failed = Some(FAILED.to_owned());
        changed.notify_all();
        return answer(Ok(None), None);
    }
    let deadline = Instant::now() + Duration::from_millis(request.wait_ms);
    loop {
        if let Some(reason) = &session.failed {
            return answer(Err("ABORTED"), Some(reason.clone()));
        }
        match request.op.as_str() {
            "insert" => {
                let value = request.value.clone().unwrap_or_default();
                if value.len() > MAX_MESSAGE_BYTES {
                    return answer(Err("TOO_LARGE"), None);
                }
                if session
                    .values
                    .get(&request.key)
                    .is_some_and(|known| *known != value)
                {
                    return answer(Err("EXISTS"), None);
                }
                session.values.insert(request.key.clone(), value);
                session.inserted.push(request.key.clone());
                changed.notify_all();
                let unconfirmed = session
                    .unconfirmed
                    .as_ref()
                    .is_some_and(|ending| request.key.ends_with(ending.as_str()));
                if unconfirmed {
                    let present = |session: &mut Session| {
                        session.failed.is_none() && session.values.contains_key(&request.key)
                    };
                    session = changed.wait_while(session, present).unwrap();
                    if let Some(reason) = &session.failed {
                        return answer(Err("ABORTED"), Some(reason.clone()));
                    }
                    return answer(Err("OUTCOME_UNKNOWN"), None);
                }
                return answer(Ok(None), None);
            }
            "delete" => {
                session.values.remove(&request.key);
                changed.notify_all();
                return answer(Ok(None), None);
            }
            "get" => {
                if let Some(value) = session.values.get(&request.key) {
                    return answer(Ok(Some(value.clone())), None);
                }
                if request.wait_ms == 0 {
                    return answer(Err("NOT_FOUND"), None);
                }
                let now = Instant::now();
                if now >= deadline {
                    return answer(Err("NOT_YET"), None);
                }
                session = changed.wait_timeout(session, deadline - now).unwrap().0;
            }
            _ => return answer(Err("INVALID"), None),
        }
    }
}
