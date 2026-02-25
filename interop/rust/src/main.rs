use shaq::mpmc;
use shaq::spsc;
use std::fs::File;
use std::thread;
use std::time::Duration;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        eprintln!("Usage: {} <spsc|mpmc> <queue-file> [count]", args[0]);
        std::process::exit(1);
    }

    let mode = &args[1];
    let path = &args[2];
    let count: u64 = args.get(3).map(|s| s.parse().unwrap()).unwrap_or(1000);

    match mode.as_str() {
        "spsc" => write_spsc(path, count),
        "mpmc" => write_mpmc(path, count),
        _ => {
            eprintln!("Unknown mode: {}", mode);
            std::process::exit(1);
        }
    }
}

fn write_spsc(path: &str, count: u64) {
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .unwrap();

    let capacity = (count as usize).next_power_of_two().max(1024);
    let file_size = spsc::minimum_file_size::<u64>(capacity);
    let mut producer = unsafe { spsc::Producer::<u64>::create(&file, file_size).unwrap() };

    for i in 0..count {
        loop {
            producer.sync();
            if producer.try_write(i).is_ok() {
                break;
            }
        }
    }
    producer.commit();

    eprintln!("rust-spsc-writer: wrote {} items", count);
    thread::sleep(Duration::from_secs(60));
}

fn write_mpmc(path: &str, count: u64) {
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .unwrap();

    let capacity = (count as usize).next_power_of_two().max(1024);
    let file_size = mpmc::minimum_file_size::<u64>(capacity);
    let producer = unsafe { mpmc::Producer::<u64>::create(&file, file_size).unwrap() };

    for i in 0..count {
        loop {
            if producer.try_write(i).is_ok() {
                break;
            }
        }
    }

    eprintln!("rust-mpmc-writer: wrote {} items", count);
    thread::sleep(Duration::from_secs(60));
}
