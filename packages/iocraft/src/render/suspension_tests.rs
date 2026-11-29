use crate::prelude::*;
use futures::{channel::mpsc, join, StreamExt};
use macro_rules_attribute::apply;
use smol::{channel, future, Timer};
use smol_macros::test;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        Arc,
    },
    time::Duration,
};

#[derive(Clone, Props)]
struct EditOnKeyProps {
    #[iocraft(required)]
    editing: Arc<AtomicBool>,
    #[iocraft(required)]
    started: channel::Sender<()>,
    #[iocraft(required)]
    finish: channel::Receiver<()>,
    #[iocraft(required)]
    edited: channel::Sender<&'static str>,
}

#[component]
fn EditOnKey(mut hooks: Hooks, props: &EditOnKeyProps) -> impl Into<AnyElement<'static>> {
    assert!(
        !props.editing.load(Relaxed),
        "rendered while the editor owned the terminal"
    );
    let system = hooks.use_context::<SystemContext>().clone();
    let props = props.clone();
    let edit = hooks.use_async_handler({
        let system = system.clone();
        move |()| {
            let system = system.clone();
            let props = props.clone();
            async move {
                let draft = system
                    .suspend(async move {
                        props.editing.store(true, Relaxed);
                        props.started.send(()).await.unwrap();
                        props.finish.recv().await.unwrap();
                        props.editing.store(false, Relaxed);
                        "Revised draft"
                    })
                    .await
                    .unwrap();
                props.edited.send(draft).await.unwrap();
            }
        }
    });
    hooks.use_terminal_events(move |event| {
        if let TerminalEvent::Key(event) = event {
            match event.code {
                KeyCode::Char('e') => edit(()),
                KeyCode::Char('q') => system.exit(),
                _ => {}
            }
        }
    });
    element!(Text(content: "Draft"))
}

#[apply(test!)]
async fn test_async_editor_handoff_redraws_and_resumes_input() {
    let editing = Arc::new(AtomicBool::new(false));
    let (started, editor_started) = channel::bounded(1);
    let (finish_editor, finish) = channel::bounded(1);
    let (edited, editor_result) = channel::bounded(1);
    let (send_key, keys) = mpsc::unbounded();
    let keys = keys.inspect({
        let editing = editing.clone();
        move |_| {
            assert!(
                !editing.load(Relaxed),
                "read input while the editor owned the terminal"
            )
        }
    });
    let mut app = element!(EditOnKey(editing, started, finish, edited));
    let mut frames = app.mock_terminal_render_loop(MockTerminalConfig::with_events(keys));
    let send_key = |key| {
        send_key
            .unbounded_send(TerminalEvent::Key(KeyEvent::new(
                KeyEventKind::Press,
                KeyCode::Char(key),
            )))
            .unwrap();
    };

    future::or(
        async {
            assert_eq!(frames.next().await.unwrap().to_string(), "Draft\n");
            send_key('e');
            let drive_editor = async {
                editor_started.recv().await.unwrap();
                send_key('x');
                future::yield_now().await;
                finish_editor.send(()).await.unwrap();
                assert_eq!(editor_result.recv().await.unwrap(), "Revised draft");
                send_key('q');
            };
            let (output, ()) = join!(
                frames.map(|canvas| canvas.to_string()).collect::<Vec<_>>(),
                drive_editor
            );
            assert_eq!(output, ["Draft\n"]);
        },
        async {
            Timer::after(Duration::from_secs(5)).await;
            panic!("the editor handoff did not finish");
        },
    )
    .await;
}
