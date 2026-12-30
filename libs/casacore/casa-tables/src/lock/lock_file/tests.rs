// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use tempfile::TempDir;

#[test]
fn automatic_creation_keeps_sync_written_since_the_missing_path_check() {
    let dir = TempDir::new().unwrap();
    let lock = LockFile::create_or_open(dir.path(), false, 5.0, false).unwrap();
    let mut expected = SyncData::new();
    expected.record_write(3, 1, true, &[true]);
    lock.write_sync_data(&expected).unwrap();
    drop(lock);

    let (fd, _) = open_lock_file(&dir.path().join(LOCK_FILE_NAME), true, false).unwrap();
    let observed = read_sync_data_from_fd(fd);
    unsafe { libc::close(fd) };
    assert_eq!(observed.unwrap(), Some(expected));
}

#[test]
fn create_lock_file_writes_zeroed_header() {
    let dir = TempDir::new().unwrap();
    let lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();

    // Read the raw header from disk.
    let lock_path = dir.path().join(LOCK_FILE_NAME);
    let data = std::fs::read(&lock_path).unwrap();
    assert!(data.len() >= SIZEREQID);
    // Request count should be 0.
    assert_eq!(&data[0..4], &[0, 0, 0, 0]);
    // All request slots should be zero.
    assert!(data[..SIZEREQID].iter().all(|&b| b == 0));

    drop(lf);
}

#[test]
fn acquire_release_write_lock() {
    let dir = TempDir::new().unwrap();
    let mut lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();

    assert!(!lf.has_lock(LockType::Write));
    assert!(lf.acquire(LockType::Write, 1).unwrap().is_acquired());
    assert!(lf.has_lock(LockType::Write));
    assert!(lf.has_lock(LockType::Read));

    assert!(lf.release().unwrap());
    assert!(!lf.has_lock(LockType::Write));
}

#[test]
fn acquire_release_read_lock() {
    let dir = TempDir::new().unwrap();
    let mut lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();

    assert!(lf.acquire(LockType::Read, 1).unwrap().is_acquired());
    assert!(lf.has_lock(LockType::Read));
    assert!(!lf.has_lock(LockType::Write));

    assert!(lf.release().unwrap());
    assert!(!lf.has_lock(LockType::Read));
}

#[test]
fn sync_data_round_trip_through_file() {
    let dir = TempDir::new().unwrap();
    let lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();

    let sync = SyncData {
        nrrow: 42,
        nrcolumn: 2,
        modify_counter: 3,
        table_change_counter: 1,
        data_man_change_counters: vec![5, 7],
    };
    lf.write_sync_data(&sync).unwrap();

    let read_back = lf.read_sync_data().unwrap().expect("sync data present");
    assert_eq!(sync, read_back);
}

#[test]
fn read_sync_data_returns_none_when_empty() {
    let dir = TempDir::new().unwrap();
    let lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();

    // Fresh lock file has no sync data.
    let result = lf.read_sync_data().unwrap();
    assert!(result.is_none());
}

#[test]
fn release_returns_false_when_not_locked() {
    let dir = TempDir::new().unwrap();
    let mut lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    assert!(!lf.release().unwrap());
}

#[test]
fn inspect_throttles_calls() {
    let dir = TempDir::new().unwrap();
    let mut lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();

    // First 25 non-forced inspect calls should return false (throttled).
    for _ in 0..25 {
        assert!(!lf.inspect(false).unwrap());
    }

    // Forced inspect should always check.
    // No requests pending, so should return false.
    assert!(!lf.inspect(true).unwrap());
}

#[test]
fn lock_refusals_are_classified_by_errno() {
    let outcome = |errno| outcome_of_failed_lock(io::Error::from_raw_os_error(errno));
    for errno in [libc::ENOLCK, libc::ENOTSUP, libc::EOPNOTSUPP] {
        assert_eq!(outcome(errno).unwrap(), FcntlOutcome::Unsupported(errno));
    }
    for errno in [libc::EAGAIN, libc::EACCES] {
        assert_eq!(outcome(errno).unwrap(), FcntlOutcome::Held);
    }
    assert_eq!(outcome(libc::EDEADLK).unwrap(), FcntlOutcome::Deadlock);
    assert!(outcome(libc::EBADF).is_err());
}

/// A file system without lock support (NFS without lockd, macOS smbfs)
/// grants every lock, as casacore does for ENOLCK, and is reported once
/// per lock file; a lock held by another process is still refused.
#[test]
fn a_file_system_without_locking_grants_locks_and_warns_once() {
    let dir = TempDir::new().unwrap();
    let lock = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    for errno in [libc::ENOTSUP, libc::EOPNOTSUPP, libc::ENOLCK] {
        assert!(
            lock.shared
                .granted(Ok(FcntlOutcome::Unsupported(errno)))
                .unwrap()
        );
    }
    assert!(
        !report_unsupported_locking(&lock.shared.path, libc::ENOTSUP),
        "the lock file is reported once"
    );
    assert!(!lock.shared.granted(Ok(FcntlOutcome::Held)).unwrap());
    assert!(
        lock.shared
            .granted(outcome_of_failed_lock(io::Error::from_raw_os_error(
                libc::EBADF
            )))
            .is_err()
    );
}

/// casacore's `FileLocker::acquire(Read)` keeps a held write lock.
#[test]
fn a_read_request_keeps_a_held_write_lock() {
    let dir = TempDir::new().unwrap();
    let mut writer = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    let mut other = LockFile::create_or_open(dir.path(), false, 5.0, false).unwrap();
    assert!(writer.acquire(LockType::Write, 1).unwrap().is_acquired());
    assert!(writer.acquire(LockType::Read, 1).unwrap().is_acquired());
    assert!(writer.has_lock(LockType::Write));
    assert_eq!(writer.shared.state().writer, Some(writer.id));
    assert_eq!(writer.shared.state().readers, 0);
    assert_eq!(
        other.acquire(LockType::Write, 1).unwrap(),
        LockOutcome::HeldInProcess
    );
    assert!(writer.release().unwrap());
    assert!(other.acquire(LockType::Write, 1).unwrap().is_acquired());
}

#[test]
fn handles_in_one_process_share_one_descriptor() {
    let dir = TempDir::new().unwrap();
    let first = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    let second = LockFile::create_or_open(dir.path(), false, 5.0, false).unwrap();
    assert!(Arc::ptr_eq(&first.shared, &second.shared));
    assert_eq!(
        registry().get(&first.key).map(|entry| entry.handles),
        Some(2)
    );
    let key = first.key;
    drop(first);
    drop(second);
    assert!(registry().get(&key).is_none());
}

#[test]
fn a_second_handle_is_refused_the_write_lock_until_the_first_releases() {
    let dir = TempDir::new().unwrap();
    let mut first = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    let mut second = LockFile::create_or_open(dir.path(), false, 5.0, false).unwrap();

    assert!(first.acquire(LockType::Write, 1).unwrap().is_acquired());
    assert_eq!(
        second.acquire(LockType::Write, 1).unwrap(),
        LockOutcome::HeldInProcess
    );
    // Waiting on a writer in this process could wait on this very
    // thread, so neither an indefinite nor a bounded wait waits.
    let started = Instant::now();
    for nattempts in [0, 3] {
        assert_eq!(
            second.acquire(LockType::Write, nattempts).unwrap(),
            LockOutcome::HeldInProcess
        );
    }
    assert!(started.elapsed() < Duration::from_secs(1));
    // Reads within one process never conflict.
    assert!(second.acquire(LockType::Read, 1).unwrap().is_acquired());
    assert!(second.release().unwrap());

    assert!(first.release().unwrap());
    assert!(second.acquire(LockType::Write, 1).unwrap().is_acquired());
    assert_eq!(
        first.acquire(LockType::Write, 1).unwrap(),
        LockOutcome::HeldInProcess
    );
}

#[test]
fn refusals_say_who_holds_the_lock() {
    let in_process = LockOutcome::HeldInProcess.refusal(LockType::Write, 0);
    assert!(in_process.contains("another handle on this table in this process"));
    let once = LockOutcome::HeldByAnotherProcess.refusal(LockType::Write, 1);
    assert!(once.contains("another process holds a read or write lock"));
    assert!(once.contains("one attempt"));
    let bounded = LockOutcome::HeldByAnotherProcess.refusal(LockType::Read, 5);
    assert!(bounded.contains("another process holds the write lock"));
    assert!(bounded.contains("5 attempts"));
    let deadlock = LockOutcome::Deadlock.refusal(LockType::Write, 0);
    assert!(deadlock.contains("would deadlock with another process waiting for this table"));
    for message in [in_process, once, bounded, deadlock] {
        assert!(!message.contains("write-locked"), "{message}");
    }
}

/// The request list is casacore's: a big-endian count followed by
/// big-endian `(pid, hostid)` pairs, host id 0.
#[test]
fn request_ids_use_the_casacore_layout() {
    let dir = TempDir::new().unwrap();
    let lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    let header = || std::fs::read(dir.path().join(LOCK_FILE_NAME)).unwrap()[..12].to_vec();

    lf.add_request_id().unwrap();
    let mut expected = 1i32.to_be_bytes().to_vec();
    expected.extend(lf.pid.to_be_bytes());
    expected.extend(0i32.to_be_bytes());
    assert_eq!(header(), expected);
    assert_eq!(lf.read_request_count().unwrap(), 1);

    lf.remove_request_id().unwrap();
    assert_eq!(header(), vec![0; 12]);
    assert_eq!(lf.read_request_count().unwrap(), 0);
}

#[test]
fn releasing_one_handle_keeps_the_lock_another_still_holds() {
    let dir = TempDir::new().unwrap();
    let mut reader = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    let mut writer = LockFile::create_or_open(dir.path(), false, 5.0, false).unwrap();
    assert!(reader.acquire(LockType::Read, 1).unwrap().is_acquired());
    assert!(writer.acquire(LockType::Write, 1).unwrap().is_acquired());
    assert_eq!(writer.shared.state().readers, 1);

    assert!(writer.release().unwrap());
    assert!(reader.has_lock(LockType::Read));
    assert_eq!(reader.shared.state().readers, 1);
    assert!(reader.shared.state().writer.is_none());

    // Dropping a handle that holds nothing leaves the reader's lock and
    // the shared descriptor in place.
    drop(writer);
    assert!(registry().contains_key(&reader.key));
    assert!(reader.release().unwrap());
}

#[test]
fn sync_data_peek_reads_through_a_registered_descriptor() {
    let dir = TempDir::new().unwrap();
    let mut holder = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    assert!(holder.acquire(LockType::Write, 1).unwrap().is_acquired());
    let sync = SyncData {
        nrrow: 7,
        nrcolumn: 1,
        modify_counter: 1,
        table_change_counter: 1,
        data_man_change_counters: vec![1],
    };
    holder.write_sync_data(&sync).unwrap();
    assert_eq!(
        read_sync_data_from_table_dir(dir.path()).unwrap(),
        Some(sync)
    );
    assert!(holder.has_lock(LockType::Write));
}

#[test]
fn a_table_held_in_this_process_is_reported_before_any_other_holder() {
    let dir = TempDir::new().unwrap();
    assert_eq!(table_holder(dir.path()).unwrap(), None, "no lock file");
    let holder = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    assert_eq!(
        table_lock_status(dir.path()).unwrap(),
        Some(TableLockStatus::Local)
    );
    assert_eq!(
        table_holder(dir.path()).unwrap(),
        Some(TableHolder::ThisProcess)
    );
    drop(holder);
    assert_eq!(table_holder(dir.path()).unwrap(), None, "closed");
}

#[test]
fn corrupt_request_counts_never_panic_or_report_negative_as_pending() {
    let dir = TempDir::new().unwrap();
    let mut lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();

    // count > NRREQID: remove_request_id_from_fd must clamp instead of panicking OOB.
    let mut header = [0u8; SIZEREQID];
    header[0..4].copy_from_slice(&40i32.to_be_bytes());
    header[4..8].copy_from_slice(&lf.pid.to_be_bytes());
    write_all_at(lf.shared.fd, &header, 0).unwrap();
    lf.remove_request_id().unwrap();
    assert_eq!(lf.read_request_count().unwrap(), (NRREQID - 1) as u32);

    // Negative count: read_request_count reports 0, inspect returns false,
    // and add_request_id clamps to slot 0 without overflow.
    header.fill(0);
    header[0..4].copy_from_slice(&(-1i32).to_be_bytes());
    write_all_at(lf.shared.fd, &header, 0).unwrap();
    assert_eq!(lf.read_request_count().unwrap(), 0);
    assert!(!lf.inspect(true).unwrap());
    lf.add_request_id().unwrap();
    assert_eq!(lf.read_request_count().unwrap(), 1);

    // i32::MAX count: add_request_id clamps to NRREQID without overflow.
    header[0..4].copy_from_slice(&i32::MAX.to_be_bytes());
    write_all_at(lf.shared.fd, &header, 0).unwrap();
    lf.add_request_id().unwrap();
    assert_eq!(lf.read_request_count().unwrap(), NRREQID as u32);
}

#[test]
fn read_sync_data_rejects_oversized_info_len_without_allocating() {
    let dir = TempDir::new().unwrap();
    let lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    write_all_at(lf.shared.fd, &u32::MAX.to_be_bytes(), SIZEREQID as i64).unwrap();
    let err = lf.read_sync_data().unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
}

#[test]
fn write_and_clear_sync_data_heal_truncated_sync_payload() {
    let dir = TempDir::new().unwrap();
    let lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();

    // Truncated payload: info_len=61 with only 10 payload bytes on disk.
    write_all_at(lf.shared.fd, &61u32.to_be_bytes(), SIZEREQID as i64).unwrap();
    write_all_at(lf.shared.fd, &[0xBE; 10], SYNC_PAYLOAD_OFFSET).unwrap();

    let valid = SyncData {
        nrrow: 4,
        nrcolumn: 1,
        modify_counter: 2,
        table_change_counter: 1,
        data_man_change_counters: vec![2],
    };
    lf.write_sync_data(&valid).unwrap();
    assert_eq!(lf.read_sync_data().unwrap(), Some(valid));

    // Re-corrupt and verify clear_sync_data also heals.
    write_all_at(lf.shared.fd, &200u32.to_be_bytes(), SIZEREQID as i64).unwrap();
    lf.clear_sync_data().unwrap();
    assert_eq!(lf.read_sync_data().unwrap(), None);
}

#[test]
fn dropping_permanent_handle_unlocks_byte2_while_non_permanent_handle_remains() {
    const INSPECT_DIR_ENV: &str = "CASA_RS_TEST_INSPECT_PERM_DIR";
    if let Some(dir) = std::env::var_os(INSPECT_DIR_ENV) {
        let status = table_lock_status(Path::new(&dir)).unwrap();
        let Some(TableLockStatus::External { permanent, .. }) = status else {
            panic!("expected external lock holder, got {status:?}");
        };
        assert!(
            !permanent,
            "byte 2 permanent mark leaked after permanent handle dropped"
        );
        return;
    }

    let dir = TempDir::new().unwrap();
    let perm = LockFile::create_or_open(dir.path(), true, 5.0, true).unwrap();
    let normal = LockFile::create_or_open(dir.path(), false, 5.0, false).unwrap();
    drop(perm);

    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "lock::lock_file::tests::dropping_permanent_handle_unlocks_byte2_while_non_permanent_handle_remains",
        ])
        .env(INSPECT_DIR_ENV, dir.path())
        .status()
        .expect("spawn inspector child");
    assert!(
        status.success(),
        "child inspector saw leaked permanent mark"
    );
    drop(normal);
}

#[test]
fn pre_cancelled_interruptible_acquire_returns_interrupted_without_taking_lock() {
    let dir = TempDir::new().unwrap();
    let mut lf = LockFile::create_or_open(dir.path(), true, 5.0, false).unwrap();
    let err = lf
        .acquire_with_reservation_interruptibly(LockType::Read, None, &|| true, |_| {
            panic!("pre-cancelled acquire should not enter contention")
        })
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Interrupted);
    assert!(err.to_string().contains("read lock"));
    assert!(!lf.has_lock(LockType::Read));
}

#[test]
fn auto_locking_rejects_stale_writes_and_save_metadata_only_enforces_locks() {
    use crate::{
        ColumnSchema, DataManagerKind, LockMode, LockOptions, Table, TableError, TableOptions,
        TableSchema,
    };
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("auto_stale_guard.tbl");
    let opts = TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan);
    let schema = TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
    let mut init = Table::with_schema(schema);
    init.add_row(RecordValue::new(vec![RecordField::new(
        "id",
        Value::Scalar(ScalarValue::Int32(10)),
    )]))
    .unwrap();
    init.keywords_mut()
        .upsert("K", Value::Scalar(ScalarValue::Int32(1)));
    init.save(opts.clone()).unwrap();

    // T1 opens AutoLocking, performs write #1 (which unlocks on completion).
    let mut t1 =
        Table::open_with_lock(opts.clone(), LockOptions::new(LockMode::AutoLocking)).unwrap();
    t1.add_row(RecordValue::new(vec![RecordField::new(
        "id",
        Value::Scalar(ScalarValue::Int32(20)),
    )]))
    .unwrap();
    assert!(!t1.has_lock(LockType::Read));

    // T2 updates keyword K=999 without changing row count and unlocks.
    {
        let mut t2 =
            Table::open_with_lock(opts.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
        assert!(t2.lock(LockType::Write, 1).unwrap());
        t2.keywords_mut()
            .upsert("K", Value::Scalar(ScalarValue::Int32(999)));
        t2.unlock().unwrap();
    }

    // Stale T1 must not clobber T2's committed K=999 via add_row or save_metadata_only.
    t1.keywords_mut()
        .upsert("OTHER", Value::Scalar(ScalarValue::Int32(42)));
    assert!(matches!(
        t1.add_row(RecordValue::new(vec![RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(30)),
        )])),
        Err(TableError::LockFailed { .. })
    ));
    assert!(!t1.has_lock(LockType::Read));
    assert!(!t1.has_lock(LockType::Write));
    assert!(matches!(
        t1.save_metadata_only(opts.clone()),
        Err(TableError::LockFailed { .. })
    ));

    // Unlocked UserLocking handle must also be refused by save_metadata_only.
    let mut user =
        Table::open_with_lock(opts.clone(), LockOptions::new(LockMode::UserLocking)).unwrap();
    user.keywords_mut()
        .upsert("K", Value::Scalar(ScalarValue::Int32(777)));
    assert!(matches!(
        user.save_metadata_only(opts.clone()),
        Err(TableError::LockFailed { .. })
    ));

    let reopened = Table::open(opts).unwrap();
    assert_eq!(
        reopened.keywords().get("K"),
        Some(&Value::Scalar(ScalarValue::Int32(999)))
    );
    assert_eq!(reopened.keywords().get("OTHER"), None);
    assert_eq!(reopened.row_count(), 2);
}
