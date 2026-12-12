use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

const KERNEL_CDN: &str = "https://cdn.kernel.org/pub/linux/kernel";
const KERNEL_VERSIONS: &[&str] = &[
    "4.19", "5.4", "5.10", "5.15", "6.1", "6.2", "6.3", "6.4", "6.5", "6.6", "6.6.7", "6.6.14",
    "6.6.21", "6.6.28",
];

pub(super) fn dataset_paths(directory: &Path, limit: Option<usize>) -> io::Result<Vec<PathBuf>> {
    prepare_dataset(directory, limit, download_archive)
}

fn prepare_dataset(
    directory: &Path,
    limit: Option<usize>,
    mut download: impl FnMut(&str, &Path) -> io::Result<()>,
) -> io::Result<Vec<PathBuf>> {
    let target_count = limit.unwrap_or(KERNEL_VERSIONS.len());
    fs::create_dir_all(directory)?;
    let mut paths = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("linux-") && name.ends_with(".tar.xz") && entry.path().is_file() {
            paths.push(entry.path());
        }
    }

    if paths.len() < target_count {
        let cache_dir = directory.join("kernel.org");
        let mut missing = Vec::new();
        for &version in KERNEL_VERSIONS {
            let filename = format!("linux-{version}.tar.xz");
            if paths.iter().any(|path| path.ends_with(&filename)) {
                continue;
            }
            let path = cache_dir.join(filename);
            if path.is_file() {
                paths.push(path);
                if paths.len() == target_count {
                    break;
                }
            } else {
                missing.push((version, path));
            }
        }

        let needed = target_count - paths.len();
        if needed > missing.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Requested {target_count} kernel versions, but only {} are available locally or from the download preset. Add more local archives or lower MARLINE_BENCH_DATASET_LIMIT.",
                    paths.len() + missing.len()
                ),
            ));
        }
        if needed > 0 {
            fs::create_dir_all(&cache_dir)?;
            for (version, path) in missing.into_iter().take(needed) {
                let major = version.split('.').next().expect("pinned version has a major number");
                let url = format!("{KERNEL_CDN}/v{major}.x/linux-{version}.tar.xz");
                cache_archive(&path, |temporary| download(&url, temporary))?;
                paths.push(path);
            }
        }
    }

    paths.sort_by_cached_key(|path| {
        let filename = path.file_name().expect("directory entry has a filename");
        let name = filename.to_string_lossy();
        let version = name.trim_start_matches("linux-").trim_end_matches(".tar.xz");
        (
            version.split('.').map(|part| part.parse::<u32>().unwrap_or(0)).collect::<Vec<_>>(),
            filename.to_owned(),
        )
    });
    paths.truncate(target_count);
    Ok(paths)
}

fn cache_archive(path: &Path, fetch: impl FnOnce(&Path) -> io::Result<()>) -> io::Result<()> {
    if path.is_file() {
        return Ok(());
    }

    let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
    let temporary = path.with_extension(format!("xz.part-{}-{stamp}", std::process::id()));
    fs::File::create_new(&temporary)?;
    let result = fetch(&temporary).and_then(|()| fs::rename(&temporary, path));
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn download_archive(url: &str, output: &Path) -> io::Result<()> {
    eprintln!("Downloading {url}");
    let mut curl = Command::new("curl");
    curl.args(["--fail", "--location", "--silent", "--show-error", "--retry", "2"])
        .args(["--connect-timeout", "15", "--max-time", "300", "--output"])
        .arg(output)
        .arg(url);
    let mut wget = Command::new("wget");
    wget.args(["--timeout=30", "--tries=3", "--output-document"]).arg(output).arg(url);
    download_with_fallback(&mut curl, &mut wget)
        .map_err(|error| io::Error::other(format!("Cannot download {url}: {error}")))?;

    let status = Command::new("xz").args(["--test", "--"]).arg(output).status()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "Invalid xz archive downloaded from {url}: {status}"
        )));
    }
    Ok(())
}

fn download_with_fallback(curl: &mut Command, wget: &mut Command) -> io::Result<()> {
    fn run(command: &mut Command) -> io::Result<()> {
        let status = command.status()?;
        if status.success() {
            return Ok(());
        }
        Err(io::Error::other(status.to_string()))
    }

    run(curl).or_else(|curl_error| {
        eprintln!("curl failed ({curl_error}), trying wget");
        run(wget).map_err(|wget_error| {
            io::Error::other(format!("curl failed ({curl_error}), wget failed ({wget_error})"))
        })
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_download_falls_back_when_curl_cannot_start() {
        let executable = std::env::current_exe().unwrap();
        let mut missing = std::process::Command::new(executable.join("missing-curl"));
        let mut fallback = std::process::Command::new(executable);
        fallback.arg("--list").stdout(std::process::Stdio::null());

        assert!(super::download_with_fallback(&mut missing, &mut fallback).is_ok());
    }

    #[test]
    fn test_dataset_paths_prefers_local_archives_in_numeric_order() {
        let directory = std::env::temp_dir().join(format!("marline-local-{}", std::process::id()));
        std::fs::create_dir(&directory).unwrap();
        for filename in ["linux-6.10.tar.xz", "linux-6.2.tar.xz", "linux-6.1.tar.xz"] {
            std::fs::write(directory.join(filename), b"local").unwrap();
        }

        let paths = super::dataset_paths(&directory, Some(2));
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(
            paths.unwrap(),
            [directory.join("linux-6.1.tar.xz"), directory.join("linux-6.2.tar.xz")]
        );
    }

    #[test]
    fn test_dataset_paths_uses_cached_preset_up_to_limit() {
        let directory = std::env::temp_dir().join(format!("marline-preset-{}", std::process::id()));
        let cache_dir = directory.join("kernel.org");
        std::fs::create_dir_all(&cache_dir).unwrap();
        let first = cache_dir.join("linux-4.19.tar.xz");
        let second = cache_dir.join("linux-5.4.tar.xz");
        std::fs::write(&first, b"cached").unwrap();
        std::fs::write(&second, b"cached").unwrap();

        let paths = super::prepare_dataset(&directory, Some(2), |_, _| {
            panic!("cached archives should be reused")
        });
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(paths.unwrap(), [first, second]);
    }

    #[test]
    fn test_dataset_fills_missing_slots_without_counting_cached_duplicates() {
        let directory = std::env::temp_dir().join(format!("marline-fill-{}", std::process::id()));
        let cache_dir = directory.join("kernel.org");
        std::fs::create_dir_all(&cache_dir).unwrap();
        let old_local = directory.join("linux-3.4.5.tar.xz");
        let local = directory.join("linux-4.19.tar.xz");
        let cached = cache_dir.join("linux-5.10.tar.xz");
        for path in [&old_local, &local, &cached, &cache_dir.join("linux-4.19.tar.xz")] {
            std::fs::write(path, b"existing").unwrap();
        }

        let mut downloads = Vec::new();
        let paths = super::prepare_dataset(&directory, Some(4), |url, path| {
            downloads.push(url.to_owned());
            std::fs::write(path, b"downloaded")
        });
        std::fs::remove_dir_all(&directory).unwrap();

        assert_eq!(downloads, ["https://cdn.kernel.org/pub/linux/kernel/v5.x/linux-5.4.tar.xz"]);
        assert_eq!(paths.unwrap(), [old_local, local, cache_dir.join("linux-5.4.tar.xz"), cached]);
    }

    #[test]
    fn test_dataset_fills_to_fourteen_by_default() {
        let directory =
            std::env::temp_dir().join(format!("marline-default-{}", std::process::id()));
        std::fs::create_dir(&directory).unwrap();
        let local = directory.join("linux-3.4.5.tar.xz");
        std::fs::write(&local, b"local").unwrap();

        let mut downloads = 0;
        let paths = super::prepare_dataset(&directory, None, |_, path| {
            downloads += 1;
            std::fs::write(path, b"downloaded")
        });
        let reused = super::prepare_dataset(&directory, None, |_, _| {
            panic!("completed dataset should be reused")
        });
        std::fs::remove_dir_all(&directory).unwrap();

        let paths = paths.unwrap();
        assert_eq!(downloads, 13);
        assert_eq!(paths.len(), 14);
        assert_eq!(paths[0], local);
        assert_eq!(paths, reused.unwrap());
    }

    #[test]
    fn test_dataset_rejects_an_unreachable_limit_before_downloading() {
        let directory = std::env::temp_dir().join(format!("marline-limit-{}", std::process::id()));
        let result = super::prepare_dataset(&directory, Some(15), |_, _| {
            panic!("unreachable limit should be rejected before downloading")
        });
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn test_cache_archive_publishes_only_successful_downloads() {
        let directory = std::env::temp_dir().join(format!("marline-cache-{}", std::process::id()));
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("linux-4.19.tar.xz");
        let failed = super::cache_archive(&path, |temporary| {
            std::fs::write(temporary, b"partial")?;
            Err(std::io::Error::other("connection interrupted"))
        });
        let remaining_files = std::fs::read_dir(&directory).unwrap().count();
        let retried =
            super::cache_archive(&path, |temporary| std::fs::write(temporary, b"archive"));
        let reused = super::cache_archive(&path, |_| panic!("cached archive should be reused"));
        let content = std::fs::read(&path);
        std::fs::remove_dir_all(&directory).unwrap();
        assert!(failed.is_err());
        assert_eq!(remaining_files, 0);
        retried.unwrap();
        reused.unwrap();
        assert_eq!(content.unwrap(), b"archive");
    }
}
