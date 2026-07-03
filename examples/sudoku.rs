use job_rs::{AsyncScope, InplaceStopSource, StaticThreadPool, just_from, starts_on, sync_wait};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const BOARD_SIZE: usize = 81;
const BOARD_DIM: usize = 9;

const INIT_VALUES: [[u8; BOARD_SIZE]; 4] = [
    [
        1, 0, 0, 9, 0, 0, 0, 8, 0, 0, 8, 0, 2, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 7, 0, 0, 0, 5, 2,
        1, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 7, 4, 0, 0, 7, 0, 0, 0, 3, 0, 0, 3, 0, 0, 0, 2,
        0, 0, 5, 0, 0, 0, 0, 0, 0, 1, 0, 0, 5, 0, 0, 0, 1, 0, 0, 0, 0,
    ],
    [
        2, 0, 1, 0, 0, 0, 0, 8, 0, 0, 8, 0, 2, 1, 9, 6, 0, 0, 0, 0, 5, 0, 0, 0, 7, 0, 0, 0, 5, 2,
        1, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 7, 4, 0, 0, 7, 0, 0, 0, 3, 0, 0, 3, 0, 0, 0, 2,
        0, 0, 5, 0, 0, 0, 0, 3, 0, 1, 0, 0, 5, 0, 0, 0, 8, 0, 0, 0, 6,
    ],
    [
        1, 0, 0, 9, 0, 0, 0, 8, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 7, 0, 0, 0, 5, 2,
        6, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 7, 4, 0, 0, 7, 0, 0, 0, 3, 0, 0, 3, 0, 0, 0, 2,
        0, 0, 5, 0, 0, 0, 0, 0, 0, 1, 0, 0, 5, 0, 0, 0, 1, 0, 0, 0, 0,
    ],
    [
        1, 0, 0, 9, 0, 0, 0, 8, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 7, 0, 0, 0, 0, 2,
        6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 7, 4, 0, 0, 0, 0, 0, 0, 3, 0, 0, 3, 0, 0, 0, 2,
        0, 0, 5, 0, 0, 0, 0, 0, 0, 1, 0, 0, 5, 0, 0, 0, 1, 0, 0, 0, 0,
    ],
];

#[derive(Clone, Copy, Default)]
struct BoardElement {
    solved: u8,
    potential_set: u16,
}

type Board = [BoardElement; BOARD_SIZE];

#[derive(Default)]
struct SolveStats {
    solutions: AtomicUsize,
    tasks: AtomicUsize,
    races: AtomicUsize,
}

struct SolveReport {
    solutions: usize,
    tasks: usize,
    races: usize,
    elapsed: Duration,
}

fn init_board(values: &[u8; BOARD_SIZE]) -> Board {
    let mut board = [BoardElement::default(); BOARD_SIZE];
    for (cell, value) in board.iter_mut().zip(values) {
        cell.solved = *value;
    }
    board
}

fn in_row(board: &Board, row: usize, col: usize, value: u8) -> bool {
    (0..BOARD_DIM).any(|c| c != col && board[row * BOARD_DIM + c].solved == value)
}

fn in_col(board: &Board, row: usize, col: usize, value: u8) -> bool {
    (0..BOARD_DIM).any(|r| r != row && board[r * BOARD_DIM + col].solved == value)
}

fn in_block(board: &Board, row: usize, col: usize, value: u8) -> bool {
    let block_row = row / 3 * 3;
    let block_col = col / 3 * 3;
    (block_row..block_row + 3).any(|r| {
        (block_col..block_col + 3)
            .any(|c| !(r == row && c == col) && board[r * BOARD_DIM + c].solved == value)
    })
}

fn fixed_board(board: &Board) -> bool {
    board.iter().all(|cell| cell.solved != 0)
}

fn valid_board(board: &Board) -> bool {
    board.iter().enumerate().all(|(index, cell)| {
        if cell.solved == 0 {
            true
        } else {
            let row = index / BOARD_DIM;
            let col = index % BOARD_DIM;
            !in_row(board, row, col, cell.solved)
                && !in_col(board, row, col, cell.solved)
                && !in_block(board, row, col, cell.solved)
        }
    })
}

fn calculate_potentials(board: &mut Board) {
    for index in 0..BOARD_SIZE {
        board[index].potential_set = 0;
        if board[index].solved == 0 {
            let row = index / BOARD_DIM;
            let col = index % BOARD_DIM;
            for potential in 1..=BOARD_DIM as u8 {
                if !in_row(board, row, col, potential)
                    && !in_col(board, row, col, potential)
                    && !in_block(board, row, col, potential)
                {
                    board[index].potential_set |= 1 << (potential - 1);
                }
            }
        }
    }
}

fn singleton_value(mask: u16) -> Option<u8> {
    if mask.count_ones() == 1 {
        Some(mask.trailing_zeros() as u8 + 1)
    } else {
        None
    }
}

fn examine_potentials(board: &mut Board) -> Option<bool> {
    let mut progress = false;
    for cell in board.iter_mut() {
        if cell.solved == 0 {
            if cell.potential_set == 0 {
                return None;
            }
            if let Some(value) = singleton_value(cell.potential_set) {
                cell.solved = value;
                progress = true;
            }
        }
    }

    valid_board(board).then_some(progress)
}

fn next_branch_cell(board: &Board, first_index: usize) -> Option<usize> {
    (first_index..BOARD_SIZE)
        .filter(|&index| board[index].solved == 0)
        .min_by_key(|&index| board[index].potential_set.count_ones())
}

fn print_board(board: &Board) {
    for row in 0..BOARD_DIM {
        for col in 0..BOARD_DIM {
            print!(" {}", board[row * BOARD_DIM + col].solved);
            if col == 2 || col == 5 {
                print!(" |");
            }
        }
        println!();
        if row == 2 || row == 5 {
            println!(" ---------------------");
        }
    }
}

fn partial_solve(
    scheduler: StaticThreadPool,
    scope: AsyncScope,
    stop: InplaceStopSource,
    stats: Arc<SolveStats>,
    mut board: Board,
    first_index: usize,
    find_one: bool,
    verbose: bool,
) {
    if stop.stop_requested() {
        stats.races.fetch_add(1, Ordering::SeqCst);
        return;
    }

    loop {
        if fixed_board(&board) {
            if stats.solutions.fetch_add(1, Ordering::SeqCst) == 0 && verbose {
                print_board(&board);
            }
            if find_one {
                stop.request_stop();
            }
            return;
        }

        calculate_potentials(&mut board);
        match examine_potentials(&mut board) {
            Some(true) => continue,
            Some(false) => break,
            None => return,
        }
    }

    let Some(index) = next_branch_cell(&board, first_index) else {
        return;
    };
    let candidates = board[index].potential_set;

    for potential in 1..=BOARD_DIM as u8 {
        if stop.stop_requested() {
            break;
        }
        if candidates & (1 << (potential - 1)) != 0 {
            let mut next = board;
            next[index].solved = potential;
            next[index].potential_set = 0;
            spawn_partial_solve(
                scheduler.clone(),
                scope.clone(),
                stop.clone(),
                stats.clone(),
                next,
                index,
                find_one,
                verbose,
            );
        }
    }
}

fn spawn_partial_solve(
    scheduler: StaticThreadPool,
    scope: AsyncScope,
    stop: InplaceStopSource,
    stats: Arc<SolveStats>,
    board: Board,
    first_index: usize,
    find_one: bool,
    verbose: bool,
) {
    let work_scheduler = scheduler.clone();
    let work_scope = scope.clone();
    let work_stop = stop.clone();
    let work_stats = stats.clone();
    scope.spawn(starts_on(
        scheduler,
        just_from(move || {
            work_stats.tasks.fetch_add(1, Ordering::SeqCst);
            partial_solve(
                work_scheduler,
                work_scope,
                work_stop,
                work_stats,
                board,
                first_index,
                find_one,
                verbose,
            );
        }),
    ));
}

fn solve(
    scheduler: StaticThreadPool,
    init_values: &[u8; BOARD_SIZE],
    find_one: bool,
    verbose: bool,
) -> SolveReport {
    let stats = Arc::new(SolveStats::default());
    let scope = AsyncScope::new();
    let stop = InplaceStopSource::new();
    let _callback = verbose.then(|| {
        stop.token().register_callback(|| {
            println!("\ncanceled\n");
        })
    });
    let start = Instant::now();

    spawn_partial_solve(
        scheduler,
        scope.clone(),
        stop,
        stats.clone(),
        init_board(init_values),
        0,
        find_one,
        verbose,
    );
    sync_wait(scope.on_empty())
        .expect("scope join failed")
        .expect("scope join stopped");

    SolveReport {
        solutions: stats.solutions.load(Ordering::SeqCst),
        tasks: stats.tasks.load(Ordering::SeqCst),
        races: stats.races.load(Ordering::SeqCst),
        elapsed: start.elapsed(),
    }
}

fn main() {
    let mut find_one_only = false;
    let mut verbose = false;
    let mut silent = false;

    for arg in std::env::args().skip(1) {
        match arg.as_str() {
            "find-one" => find_one_only = true,
            "verbose" => verbose = true,
            "silent" => silent = true,
            other => eprintln!("unrecognized argument: -> {other}"),
        }
    }

    if silent {
        verbose = false;
    }

    let threads = std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1)
        .min(8);
    let pool = StaticThreadPool::new(threads);
    let modes: &[bool] = if find_one_only {
        &[true]
    } else {
        &[false, true]
    };

    for init_values in &INIT_VALUES {
        for &find_one in modes {
            let report = solve(pool.scheduler(), init_values, find_one, verbose);
            if !silent {
                let seconds = report.elapsed.as_secs_f64();
                if find_one {
                    println!(
                        "Sudoku: Time for first solution using {:5} tasks with {:5} races: {:9.6}s",
                        report.tasks, report.races, seconds
                    );
                } else {
                    println!(
                        "Sudoku: Time for all {:6} solutions using {:7} tasks: {:9.6}s",
                        report.solutions, report.tasks, seconds
                    );
                }
            }
        }
    }
}
