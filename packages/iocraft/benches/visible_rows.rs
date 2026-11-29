mod support;

use criterion::{criterion_group, criterion_main, Criterion};
use iocraft::{
    prelude::*,
    taffy::{Dimension, Size, Style},
};
use support::{measure_repaints, LOREM};

const ROWS: usize = 20_000;

#[derive(Default, Props)]
struct DrawRowsProps {
    use_range: bool,
}

struct DrawRows(bool);

impl Component for DrawRows {
    type Props<'a> = DrawRowsProps;

    fn new(props: &Self::Props<'_>) -> Self {
        Self(props.use_range)
    }

    fn update(
        &mut self,
        props: &mut Self::Props<'_>,
        _hooks: Hooks,
        updater: &mut ComponentUpdater,
    ) {
        self.0 = props.use_range;
        updater.set_layout_style(Style {
            size: Size {
                width: Dimension::Percent(1.0),
                height: Dimension::Length(ROWS as f32),
            },
            ..Default::default()
        });
    }

    fn draw(&mut self, drawer: &mut ComponentDrawer) {
        let rows = if self.0 {
            drawer.visible_rows()
        } else {
            0..ROWS
        };
        let mut canvas = drawer.canvas();
        for row in rows {
            let y = row as isize;
            if self.0 || canvas.cell(0, y).is_some() {
                canvas.set_text(
                    0,
                    y,
                    &format!("Row {row}: {LOREM}"),
                    CanvasTextStyle::default(),
                );
            }
        }
    }
}

fn benchmark(c: &mut Criterion) {
    let mut group = c.benchmark_group("scroll/custom-draw-20000");
    for (name, use_range) in [("test-each-row", false), ("visible-rows", true)] {
        let wheel = TerminalEvent::FullscreenMouse(FullscreenMouseEvent::new(
            MouseEventKind::ScrollDown,
            10,
            10,
        ));
        group.bench_function(name, |b| {
            b.iter_custom(|iterations| {
                (0..iterations)
                    .map(|_| {
                        let mut app = element! {
                            View(width: 120, height: 40) {
                                ScrollView {
                                    DrawRows(use_range)
                                }
                            }
                        };
                        measure_repaints(&mut app, wheel.clone(), 20)
                    })
                    .sum()
            });
        });
    }
    group.finish();
}

criterion_group!(benches, benchmark);
criterion_main!(benches);
