#![cfg(test)]
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use t4_fuzz::FuzzTargets;

struct CorpusReplayTarget {
    name: &'static str,
    replay: fn(&[u8]),
}

impl CorpusReplayTarget {
    // Each corpus uses the same backend as its nightly fuzz job.
    #[cfg(not(t4_simulated))]
    const ACTIVE: &[Self] = &[
        Self::new("cache_equivalence", FuzzTargets::cache_equivalence),
        Self::new("frames", FuzzTargets::frames),
        Self::new("log_base", FuzzTargets::log_base),
        Self::new("log_records", FuzzTargets::log_records),
    ];
    #[cfg(t4_simulated)]
    const ACTIVE: &[Self] = &[
        Self::new("shared_owner", FuzzTargets::shared_owner),
        Self::new("shared_mode", FuzzTargets::shared_mode),
    ];

    const fn new(name: &'static str, replay: fn(&[u8])) -> Self {
        Self { name, replay }
    }

    fn replay_corpus(&self, root: &Path) -> io::Result<usize> {
        let entries = match fs::read_dir(root.join(self.name)) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
            Err(error) => return Err(error),
        };
        let mut count = 0;
        for entry in entries {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                let path = entry.path();
                eprintln!("Replay {}", path.display());
                (self.replay)(&fs::read(path)?);
                count += 1;
            }
        }
        Ok(count)
    }

    fn require_nonempty_from_env() -> bool {
        std::env::var_os("T4_REQUIRE_NONEMPTY_CORPUS")
            .is_some_and(|val| !val.is_empty() && val != "0")
    }

    fn replay_all(root: &Path, require_nonempty: bool) -> io::Result<()> {
        for target in Self::ACTIVE {
            let count = target.replay_corpus(root)?;
            eprintln!("{} replayed {count} files", target.name);
            if require_nonempty && count == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "T4_REQUIRE_NONEMPTY_CORPUS is set, but target '{}' replayed 0 corpus files under '{}'",
                        target.name,
                        root.display()
                    ),
                ));
            }
        }
        Ok(())
    }
}

#[test]
fn replay_restored_corpora() -> io::Result<()> {
    let root = std::env::var_os("T4_FUZZ_CORPUS_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("corpus"));
    CorpusReplayTarget::replay_all(&root, CorpusReplayTarget::require_nonempty_from_env())
}

#[test]
fn replay_synthetic_corpora() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    assert_eq!(
        CorpusReplayTarget::replay_all(root.path(), true)
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotFound
    );
    CorpusReplayTarget::replay_all(root.path(), false)?;
    for target in CorpusReplayTarget::ACTIVE {
        assert_eq!(target.replay_corpus(root.path())?, 0);
        let dir = root.path().join(target.name);
        fs::create_dir(&dir)?;
        assert_eq!(
            CorpusReplayTarget::replay_all(root.path(), true)
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
        fs::write(dir.join("empty"), [])?;
        fs::write(dir.join("zeros"), [0; 64])?;
        fs::write(dir.join("ones"), [1; 64])?;
        assert_eq!(target.replay_corpus(root.path())?, 3);
    }
    CorpusReplayTarget::replay_all(root.path(), true)?;
    Ok(())
}
