//! Our server tells calg when a calendar changes: the JMAP event stream of a person, against a fake JMAP server.

mod jmap;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use calg::push::{Ended, PushConfig, PushSource, run};
use jmap::{Jmap, Tokens};
use tokio::sync::watch;

fn fast() -> PushConfig {
    PushConfig {
        ping: 30,
        debounce: Duration::from_millis(150),
        backoff: (Duration::from_millis(60), Duration::from_millis(240)),
    }
}

struct Running {
    kicks: Arc<AtomicUsize>,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<Ended>,
}

impl Running {
    fn kicks(&self) -> usize {
        self.kicks.load(Ordering::SeqCst)
    }
}

fn start(j: &Jmap, bearer: Arc<Tokens>, cfg: PushConfig) -> Running {
    let kicks = Arc::new(AtomicUsize::new(0));
    let (stop, stopped) = watch::channel(false);
    let counter = kicks.clone();
    let source = PushSource {
        session_url: j.session_url(),
        bearer,
    };
    let task = tokio::spawn(run(
        source,
        cfg,
        stopped,
        Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }),
    ));
    Running { kicks, stop, task }
}

async fn pause(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

#[tokio::test]
async fn a_burst_of_state_changes_is_one_kick() {
    let j = jmap::serve().await;
    j.accept("t0");
    let r = start(&j, Tokens::new("t0"), fast());
    assert!(j.until(2000, |j| j.open() == 1).await, "the stream opens");
    let q = &j.streams()[0];
    assert!(
        q.contains("types=CalendarEvent,Calendar")
            && q.contains("closeafter=no")
            && q.contains("ping=30"),
        "the template is filled: {q}"
    );
    assert_eq!(r.kicks(), 0, "opening the first stream kicks nothing");

    // five changes, keep-alives and a mail-only change inside one window
    for _ in 0..5 {
        j.change(&["CalendarEvent"]);
        j.ping();
    }
    j.change(&["Email"]);
    pause(600).await;
    assert_eq!(r.kicks(), 1, "one kick for the burst");

    // a change after the window is the next kick; a mail change alone is none
    j.change(&["Email"]);
    j.ping();
    pause(400).await;
    assert_eq!(r.kicks(), 1, "mail and keep-alives never kick");
    j.change(&["Calendar"]);
    pause(400).await;
    assert_eq!(r.kicks(), 2);

    r.stop.send(true).expect("stop");
    assert_eq!(r.task.await.expect("task"), Ended::Stopped);
}

#[tokio::test]
async fn a_dropped_stream_is_opened_again_and_owes_one_kick() {
    let j = jmap::serve().await;
    j.accept("t0");
    let r = start(&j, Tokens::new("t0"), fast());
    assert!(j.until(2000, |j| j.open() == 1).await);
    j.close();
    assert!(
        j.until(3000, |j| j.streams().len() == 2 && j.open() == 1)
            .await,
        "the stream is open again: {:?}",
        j.streams()
    );
    pause(500).await;
    assert_eq!(
        r.kicks(),
        1,
        "changes may have come while it was down: one kick, once it is back"
    );
    j.change(&["CalendarEvent"]);
    pause(400).await;
    assert_eq!(r.kicks(), 2, "the new stream works");
    r.stop.send(true).expect("stop");
    r.task.await.expect("task");
}

#[tokio::test]
async fn a_401_asks_for_a_fresh_token_once() {
    let j = jmap::serve().await;
    // the first token is stale; the one after a rejection is good
    j.accept("t1");
    let tokens = Tokens::new("t0");
    let r = start(&j, tokens.clone(), fast());
    assert!(j.until(2000, |j| j.open() == 1).await, "it gets in");
    assert_eq!(tokens.rejections(), 1, "the token was forgotten once");
    assert_eq!(
        j.sessions(),
        2,
        "the session was asked twice: refused, then accepted"
    );
    r.stop.send(true).expect("stop");
    r.task.await.expect("task");
}

#[tokio::test]
async fn a_login_that_stays_refused_backs_off() {
    let j = jmap::serve().await;
    // nobody is accepted
    let tokens = Tokens::new("t0");
    let cfg = PushConfig {
        backoff: (Duration::from_millis(400), Duration::from_millis(2000)),
        ..fast()
    };
    let r = start(&j, tokens.clone(), cfg);
    pause(200).await;
    assert_eq!(
        j.sessions(),
        2,
        "one try with the token and one with a fresh one, then it waits"
    );
    assert_eq!(tokens.rejections(), 2);
    assert_eq!(j.open(), 0);
    assert!(j.streams().is_empty(), "no stream was asked for");
    pause(500).await;
    assert_eq!(
        j.sessions(),
        4,
        "the next try came after the delay, not before"
    );
    r.stop.send(true).expect("stop");
    assert_eq!(r.task.await.expect("task"), Ended::Stopped);
}

#[tokio::test]
async fn a_session_without_an_event_source_leaves_the_timer_alone() {
    let j = jmap::serve().await;
    j.accept("t0");
    j.state.lock().expect("lock").no_event_source = true;
    let r = start(&j, Tokens::new("t0"), fast());
    assert_eq!(r.task.await.expect("task"), Ended::NoEventSource);
    assert!(j.streams().is_empty());
}

#[tokio::test]
async fn a_server_that_refuses_the_type_names_is_asked_for_everything() {
    let j = jmap::serve().await;
    j.accept("t0");
    j.state.lock().expect("lock").only_all_types = true;
    let r = start(&j, Tokens::new("t0"), fast());
    assert!(j.until(2000, |j| j.open() == 1).await);
    let q = j.streams();
    assert!(q[0].contains("types=CalendarEvent,Calendar"), "{q:?}");
    assert!(q[1].contains("types=*"), "{q:?}");
    // everything arrives; only the calendar change counts
    j.change(&["Email", "Mailbox"]);
    pause(400).await;
    assert_eq!(r.kicks(), 0);
    j.change(&["Email", "CalendarEvent"]);
    pause(400).await;
    assert_eq!(r.kicks(), 1);
    r.stop.send(true).expect("stop");
    r.task.await.expect("task");
}

#[tokio::test]
async fn the_stop_signal_ends_the_stream() {
    let j = jmap::serve().await;
    j.accept("t0");
    let r = start(&j, Tokens::new("t0"), fast());
    assert!(j.until(2000, |j| j.open() == 1).await);
    r.stop.send(true).expect("stop");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), r.task)
            .await
            .expect("it ends")
            .expect("task"),
        Ended::Stopped
    );
}
