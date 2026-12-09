use std::{
    fmt,
    fs::File,
    io::{self, Seek as _, SeekFrom, Write as _},
    sync::{Mutex, MutexGuard, PoisonError},
};

use chrono::{DateTime, SecondsFormat, Utc};

use super::view::{ClusterView, RenderMode};

const COLUMNS: usize = 8;

const HEADER: [&str; COLUMNS] = [
    "scan_time",
    "status",
    "cluster",
    "primary",
    "replicas",
    "lag_bytes",
    "reason",
    "details_json",
];

/// A CSV write that did not reach the file.
#[derive(Debug, PartialEq, Eq)]
pub struct CsvFailure {
    path: String,
    cause: String,
}

impl fmt::Display for CsvFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "csv write failed: {}: {}", self.path, self.cause)
    }
}

/// Where encoded records go.
trait Sink: Send {
    /// Writes all of `bytes` at the end. On error any prefix of `bytes` may
    /// have been written.
    fn append(&mut self, bytes: &[u8]) -> io::Result<()>;

    /// Discards everything past `len` and continues appending from there.
    fn rewind_to(&mut self, len: u64) -> io::Result<()>;
}

impl Sink for File {
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.write_all(bytes)
    }

    fn rewind_to(&mut self, len: u64) -> io::Result<()> {
        self.set_len(len)?;
        self.seek(SeekFrom::Start(len))?;
        Ok(())
    }
}

struct State {
    sink: Box<dyn Sink>,
    /// Length of the output up to the end of the last complete record; `None`
    /// once a failed rewind has made it unknown.
    intact_len: Option<u64>,
    /// A failed write may have left part of a record at the end.
    torn: bool,
    /// First failure since the last [`CsvFile::take_failure`].
    failure: Option<String>,
}

impl State {
    /// Appends one encoded record. A record that fails is dropped: it is
    /// neither retried nor written later.
    fn append_record(&mut self, record: &[u8]) -> io::Result<()> {
        if self.torn {
            self.restore_record_boundary()?;
        }
        if let Err(e) = self.sink.append(record) {
            self.torn = !self.rewind_to_intact();
            return Err(e);
        }
        if let Some(len) = &mut self.intact_len {
            *len += record.len() as u64;
        }
        Ok(())
    }

    fn rewind_to_intact(&mut self) -> bool {
        self.intact_len
            .is_some_and(|len| self.sink.rewind_to(len).is_ok())
    }

    /// Removes the fragment a failed write left behind. Where the sink cannot
    /// be rewound, a line terminator ends the fragment instead.
    fn restore_record_boundary(&mut self) -> io::Result<()> {
        if !self.rewind_to_intact() {
            self.intact_len = None;
            self.sink.append(b"\n")?;
        }
        self.torn = false;
        Ok(())
    }

    fn note<E: fmt::Display>(&mut self, result: Result<(), E>) {
        if let Err(e) = result {
            self.failure.get_or_insert_with(|| e.to_string());
        }
    }
}

/// The CSV output of one process run: created once, then appended to by every
/// scan iteration.
pub struct CsvFile {
    path: String,
    state: Mutex<State>,
}

impl fmt::Debug for CsvFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CsvFile")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl CsvFile {
    /// Creates or truncates the file at `path` and writes the header.
    pub(crate) fn create(path: &str) -> Result<Self, CsvFailure> {
        let file = File::create(path).map_err(|e| failure(path, &e))?;
        Self::from_sink(path, Box::new(file))
    }

    fn from_sink(path: &str, mut sink: Box<dyn Sink>) -> Result<Self, CsvFailure> {
        let header = encode(&HEADER).map_err(|e| failure(path, &e))?;
        sink.append(&header).map_err(|e| failure(path, &e))?;

        Ok(Self {
            path: path.to_owned(),
            state: Mutex::new(State {
                sink,
                intact_len: Some(header.len() as u64),
                torn: false,
                failure: None,
            }),
        })
    }

    /// Appends one row stamped with `scan_time` in a single write. A failure
    /// is kept for [`Self::take_failure`] and the row is dropped.
    pub(crate) fn write_row(&self, scan_time: DateTime<Utc>, view: &ClusterView) {
        let [
            status,
            cluster,
            primary,
            replicas,
            lag_bytes,
            reason,
            details_json,
        ] = fields(view);
        let encoded = encode(&[
            format_scan_time(scan_time),
            status,
            cluster,
            primary,
            replicas,
            lag_bytes,
            reason,
            details_json,
        ]);

        let mut state = self.lock();
        match encoded {
            Ok(record) => {
                let result = state.append_record(&record);
                state.note(result);
            }
            Err(e) => state.note(Err(e)),
        }
    }

    /// Whether every row since the last [`Self::take_failure`] reached the file.
    pub(crate) fn finish_scan(&self) -> bool {
        self.lock().failure.is_none()
    }

    /// The first failure since the previous call, if any.
    pub(crate) fn take_failure(&self) -> Option<CsvFailure> {
        let cause = self.lock().failure.take()?;
        Some(CsvFailure {
            path: self.path.clone(),
            cause,
        })
    }

    pub(crate) fn path(&self) -> &str {
        &self.path
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn failure(path: &str, cause: &dyn fmt::Display) -> CsvFailure {
    CsvFailure {
        path: path.to_owned(),
        cause: cause.to_string(),
    }
}

/// One record as an RFC 4180 line. The array length keeps every record at the
/// header's field count.
fn encode<T: AsRef<[u8]>>(record: &[T; COLUMNS]) -> Result<Vec<u8>, String> {
    let mut writer = ::csv::Writer::from_writer(Vec::new());
    writer.write_record(record).map_err(|e| e.to_string())?;
    writer.into_inner().map_err(|e| e.to_string())
}

fn format_scan_time(scan_time: DateTime<Utc>) -> String {
    scan_time.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// The columns after `scan_time`, unencoded.
pub(crate) fn fields(view: &ClusterView) -> [String; COLUMNS - 1] {
    [
        view.status.as_str().to_owned(),
        view.name.clone(),
        view.primary_content(RenderMode::Plain),
        view.replicas_content(RenderMode::Plain),
        view.lag_bytes.map_or_default(|l| l.to_string()),
        view.reason.short.clone(),
        view.reason.details_json.clone(),
    ]
}

#[cfg(test)]
mod tests {
    use std::{
        io,
        path::Path,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use chrono::TimeZone as _;
    use pretty_assertions::assert_eq;

    use super::super::view::{
        NodeView, PrimaryView, ReasonView, ReplicaView, ReplicasView, Status,
    };
    use super::*;

    const FIRST_SCAN: &str = "2026-01-02T03:04:05Z";
    const SECOND_SCAN: &str = "2026-01-02T03:05:05Z";

    const SPLIT_BRAIN_REASON: &str = "SplitBrain: keep db002@sto2 (TL=12, has quorum), \
                                      demote db001@sto1 (TL=11, quorum unsatisfied)";
    const SPLIT_BRAIN_DETAILS: &str =
        r#"{"true_primary":"db002","stale_primaries":["db001"],"confidence":"BestEffort"}"#;
    const UNDESIGNATED_REASON: &str =
        "CONFLICTING/SplitBrain: cannot determine true primary (insufficient evidence)";
    const UNDESIGNATED_DETAILS: &str =
        r#"{"true_primary":null,"stale_primaries":[],"candidates":["db001","db002"]}"#;

    fn first_scan() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap()
    }

    fn second_scan() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 2, 3, 5, 5).unwrap()
    }

    fn node(display: &str, timeline: Option<i32>) -> NodeView {
        NodeView {
            display: display.to_owned(),
            timeline,
        }
    }

    fn reason(short: &str, details_json: &str) -> ReasonView {
        ReasonView {
            short: short.to_owned(),
            details_json: details_json.to_owned(),
        }
    }

    fn healthy_with_two_replicas() -> ClusterView {
        ClusterView {
            status: Status::Healthy,
            name: "dev-pg-app001".to_owned(),
            primary: PrimaryView::Single(node("db001@sto1", Some(7))),
            replicas: ReplicasView::List(vec![
                ReplicaView {
                    node: node("db002", Some(7)),
                    conn_count: 1,
                },
                ReplicaView {
                    node: node("db003", Some(7)),
                    conn_count: 1,
                },
            ]),
            lag_bytes: Some(0),
            disk: "-".to_owned(),
            reason: reason("-", "{}"),
            failover: false,
        }
    }

    fn designated_split_brain() -> ClusterView {
        ClusterView {
            status: Status::Critical,
            name: "dev-pg-app002".to_owned(),
            primary: PrimaryView::SplitBrain {
                true_primary: node("db002@sto2", Some(12)),
                stale: vec![node("db001@sto1", Some(11))],
            },
            replicas: ReplicasView::SplitBrainFollowing(vec![(
                node("db003@sto3", None),
                node("db002@sto2", None),
            )]),
            lag_bytes: None,
            disk: "-".to_owned(),
            reason: reason(SPLIT_BRAIN_REASON, SPLIT_BRAIN_DETAILS),
            failover: false,
        }
    }

    fn undesignated_split_brain() -> ClusterView {
        ClusterView {
            status: Status::Critical,
            name: "dev-pg-app003".to_owned(),
            primary: PrimaryView::SplitBrainUndesignated(vec![
                node("db001@sto1", Some(12)),
                node("db002@sto2", Some(12)),
            ]),
            replicas: ReplicasView::SplitBrainUndesignated(vec![node("db003@sto3", None)]),
            lag_bytes: None,
            disk: "-".to_owned(),
            reason: reason(UNDESIGNATED_REASON, UNDESIGNATED_DETAILS),
            failover: false,
        }
    }

    /// Every record of the file, header included.
    fn parse(path: &Path) -> Vec<Vec<String>> {
        ::csv::ReaderBuilder::new()
            .has_headers(false)
            .flexible(true)
            .from_path(path)
            .unwrap()
            .records()
            .map(|record| record.unwrap().iter().map(str::to_owned).collect())
            .collect()
    }

    fn owned(fields: &[&str]) -> Vec<String> {
        fields.iter().map(|&field| field.to_owned()).collect()
    }

    #[test]
    fn rows_parse_back_to_the_rendered_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scan.csv");
        let csv = CsvFile::create(path.to_str().unwrap()).unwrap();

        csv.write_row(first_scan(), &healthy_with_two_replicas());
        csv.write_row(first_scan(), &designated_split_brain());
        csv.write_row(first_scan(), &undesignated_split_brain());
        assert!(csv.finish_scan(), "every row and the flush succeed");

        let records = parse(&path);
        assert_eq!(
            records,
            [
                owned(&[
                    "scan_time",
                    "status",
                    "cluster",
                    "primary",
                    "replicas",
                    "lag_bytes",
                    "reason",
                    "details_json",
                ]),
                owned(&[
                    FIRST_SCAN,
                    "HEALTHY",
                    "dev-pg-app001",
                    "db001@sto1",
                    "db002,db003",
                    "0",
                    "-",
                    "{}",
                ]),
                owned(&[
                    FIRST_SCAN,
                    "CRITICAL",
                    "dev-pg-app002",
                    "db002@sto2 vs db001@sto1",
                    "db003@sto3->db002@sto2",
                    "",
                    SPLIT_BRAIN_REASON,
                    SPLIT_BRAIN_DETAILS,
                ]),
                owned(&[
                    FIRST_SCAN,
                    "CRITICAL",
                    "dev-pg-app003",
                    "? db001@sto1/db002@sto2",
                    "db003@sto3->?",
                    "",
                    UNDESIGNATED_REASON,
                    UNDESIGNATED_DETAILS,
                ]),
            ]
        );
        for record in &records {
            assert_eq!(record.len(), HEADER.len(), "field count of {record:?}");
        }
    }

    #[test]
    fn rows_are_encoded_as_rfc_4180_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scan.csv");
        let csv = CsvFile::create(path.to_str().unwrap()).unwrap();

        csv.write_row(first_scan(), &healthy_with_two_replicas());
        csv.write_row(first_scan(), &designated_split_brain());
        csv.finish_scan();

        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "scan_time,status,cluster,primary,replicas,lag_bytes,reason,details_json\n\
             2026-01-02T03:04:05Z,HEALTHY,dev-pg-app001,db001@sto1,\"db002,db003\",0,-,{}\n\
             2026-01-02T03:04:05Z,CRITICAL,dev-pg-app002,db002@sto2 vs db001@sto1,\
             db003@sto3->db002@sto2,,\
             \"SplitBrain: keep db002@sto2 (TL=12, has quorum), \
             demote db001@sto1 (TL=11, quorum unsatisfied)\",\
             \"{\"\"true_primary\"\":\"\"db002\"\",\"\"stale_primaries\"\":[\"\"db001\"\"],\
             \"\"confidence\"\":\"\"BestEffort\"\"}\"\n"
        );
    }

    #[test]
    fn quote_and_line_breaks_survive_the_round_trip() {
        const REASON: &str = "said \"no\",\nthen\r\nstopped";
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scan.csv");
        let csv = CsvFile::create(path.to_str().unwrap()).unwrap();
        let view = ClusterView {
            reason: reason(REASON, "{}"),
            ..healthy_with_two_replicas()
        };

        csv.write_row(first_scan(), &view);
        csv.finish_scan();

        let records = parse(&path);
        assert_eq!(records.len(), 2, "{records:?}");
        assert_eq!(records[1].len(), HEADER.len(), "{records:?}");
        assert_eq!(records[1][6], REASON);
    }

    #[test]
    fn primary_and_replicas_carry_no_timeline_sigils() {
        let [_, _, primary, replicas, ..] = fields(&designated_split_brain());

        assert_eq!(primary, "db002@sto2 vs db001@sto1");
        assert_eq!(replicas, "db003@sto3->db002@sto2");
    }

    #[test]
    fn second_scan_appends_below_a_single_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scan.csv");
        let csv = CsvFile::create(path.to_str().unwrap()).unwrap();

        csv.write_row(first_scan(), &healthy_with_two_replicas());
        csv.write_row(first_scan(), &designated_split_brain());
        csv.finish_scan();
        csv.write_row(second_scan(), &designated_split_brain());
        csv.finish_scan();

        let stamped: Vec<(String, String)> = parse(&path)
            .into_iter()
            .map(|record| (record[0].clone(), record[2].clone()))
            .collect();
        assert_eq!(
            stamped,
            [
                ("scan_time".to_owned(), "cluster".to_owned()),
                (FIRST_SCAN.to_owned(), "dev-pg-app001".to_owned()),
                (FIRST_SCAN.to_owned(), "dev-pg-app002".to_owned()),
                (SECOND_SCAN.to_owned(), "dev-pg-app002".to_owned()),
            ]
        );
    }

    #[test]
    fn scan_without_rows_keeps_earlier_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scan.csv");
        let csv = CsvFile::create(path.to_str().unwrap()).unwrap();

        csv.write_row(first_scan(), &designated_split_brain());
        csv.finish_scan();
        assert!(csv.finish_scan(), "an empty scan succeeds");

        assert_eq!(parse(&path).len(), 2);
    }

    #[test]
    fn rows_are_on_disk_before_the_scan_finishes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scan.csv");
        let csv = CsvFile::create(path.to_str().unwrap()).unwrap();

        assert_eq!(parse(&path), [owned(&HEADER)]);

        csv.write_row(first_scan(), &designated_split_brain());

        assert_eq!(parse(&path).len(), 2);
    }

    #[test]
    fn creating_on_an_existing_path_truncates() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scan.csv");
        let earlier_run = CsvFile::create(path.to_str().unwrap()).unwrap();
        earlier_run.write_row(first_scan(), &healthy_with_two_replicas());
        earlier_run.finish_scan();
        drop(earlier_run);

        let csv = CsvFile::create(path.to_str().unwrap()).unwrap();
        csv.finish_scan();

        assert_eq!(parse(&path), [owned(&HEADER)]);
    }

    #[test]
    fn unwritable_path_fails_at_creation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing").join("scan.csv");
        let path = path.to_str().unwrap();

        let failure = CsvFile::create(path).expect_err("the directory does not exist");

        let message = failure.to_string();
        assert!(
            message.starts_with(&format!("csv write failed: {path}: ")),
            "{message}"
        );
    }

    const HEADER_LINE: &str =
        "scan_time,status,cluster,primary,replicas,lag_bytes,reason,details_json\n";
    const HEALTHY_LINE_SECOND_SCAN: &str =
        "2026-01-02T03:05:05Z,HEALTHY,dev-pg-app001,db001@sto1,\"db002,db003\",0,-,{}\n";

    /// In-memory sink that accepts `budget` more bytes and fails from then on.
    struct MemorySink {
        bytes: Arc<Mutex<Vec<u8>>>,
        budget: Arc<AtomicUsize>,
        rewindable: bool,
    }

    impl Sink for MemorySink {
        fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
            let budget = self.budget.load(Ordering::Relaxed);
            let accepted = budget.min(bytes.len());
            self.bytes
                .lock()
                .unwrap()
                .extend_from_slice(&bytes[..accepted]);
            if accepted < bytes.len() {
                self.budget.store(0, Ordering::Relaxed);
                return Err(io::Error::other("disk full"));
            }
            if budget != usize::MAX {
                self.budget.store(budget - accepted, Ordering::Relaxed);
            }
            Ok(())
        }

        fn rewind_to(&mut self, len: u64) -> io::Result<()> {
            if !self.rewindable {
                return Err(io::Error::other("not seekable"));
            }
            self.bytes
                .lock()
                .unwrap()
                .truncate(usize::try_from(len).unwrap());
            Ok(())
        }
    }

    struct Memory {
        csv: CsvFile,
        bytes: Arc<Mutex<Vec<u8>>>,
        budget: Arc<AtomicUsize>,
    }

    impl Memory {
        fn new(rewindable: bool) -> Self {
            let bytes = Arc::new(Mutex::new(Vec::new()));
            let budget = Arc::new(AtomicUsize::new(usize::MAX));
            let csv = CsvFile::from_sink(
                "scan.csv",
                Box::new(MemorySink {
                    bytes: Arc::clone(&bytes),
                    budget: Arc::clone(&budget),
                    rewindable,
                }),
            )
            .unwrap();
            Self { csv, bytes, budget }
        }

        fn accept_bytes(&self, budget: usize) {
            self.budget.store(budget, Ordering::Relaxed);
        }

        fn recover(&self) {
            self.accept_bytes(usize::MAX);
        }

        fn content(&self) -> String {
            String::from_utf8(self.bytes.lock().unwrap().clone()).unwrap()
        }

        fn failure(&self) -> Option<String> {
            self.csv.take_failure().map(|failure| failure.to_string())
        }
    }

    const DISK_FULL: &str = "csv write failed: scan.csv: disk full";

    #[test]
    fn header_write_failure_fails_creation() {
        let sink = MemorySink {
            bytes: Arc::default(),
            budget: Arc::new(AtomicUsize::new(4)),
            rewindable: true,
        };

        let failure =
            CsvFile::from_sink("scan.csv", Box::new(sink)).expect_err("the header does not fit");

        assert_eq!(failure.to_string(), DISK_FULL);
    }

    #[test]
    fn row_write_failure_is_reported_once_and_success_is_not_claimed() {
        let memory = Memory::new(true);

        memory
            .csv
            .write_row(first_scan(), &healthy_with_two_replicas());
        assert!(memory.csv.finish_scan(), "a scan whose writes all succeed");
        assert_eq!(memory.failure(), None);

        memory.accept_bytes(0);
        memory
            .csv
            .write_row(second_scan(), &healthy_with_two_replicas());
        memory
            .csv
            .write_row(second_scan(), &designated_split_brain());

        assert!(!memory.csv.finish_scan(), "a scan with a failed row");
        assert_eq!(memory.failure().as_deref(), Some(DISK_FULL));
        assert_eq!(memory.failure(), None);
    }

    #[test]
    fn every_failing_scan_reports_once() {
        let memory = Memory::new(true);
        memory.accept_bytes(0);

        for scan_time in [first_scan(), second_scan()] {
            memory
                .csv
                .write_row(scan_time, &healthy_with_two_replicas());
            memory.csv.write_row(scan_time, &designated_split_brain());

            assert!(!memory.csv.finish_scan(), "a failing scan");
            assert_eq!(memory.failure().as_deref(), Some(DISK_FULL));
            assert_eq!(memory.failure(), None);
        }
    }

    #[test]
    fn torn_row_is_removed_before_the_next_row() {
        let memory = Memory::new(true);

        memory.accept_bytes(10);
        memory
            .csv
            .write_row(first_scan(), &designated_split_brain());
        assert_eq!(memory.failure().as_deref(), Some(DISK_FULL));

        memory.recover();
        memory
            .csv
            .write_row(second_scan(), &healthy_with_two_replicas());

        assert!(memory.csv.finish_scan(), "the scan after recovery");
        assert_eq!(
            memory.content(),
            format!("{HEADER_LINE}{HEALTHY_LINE_SECOND_SCAN}")
        );
    }

    #[test]
    fn failed_rows_are_dropped_and_never_replayed() {
        let memory = Memory::new(true);

        memory.accept_bytes(0);
        memory
            .csv
            .write_row(first_scan(), &designated_split_brain());
        memory
            .csv
            .write_row(first_scan(), &undesignated_split_brain());
        assert_eq!(memory.failure().as_deref(), Some(DISK_FULL));

        memory.recover();
        memory
            .csv
            .write_row(second_scan(), &healthy_with_two_replicas());
        memory
            .csv
            .write_row(second_scan(), &healthy_with_two_replicas());

        assert_eq!(
            memory.content(),
            format!("{HEADER_LINE}{HEALTHY_LINE_SECOND_SCAN}{HEALTHY_LINE_SECOND_SCAN}")
        );
    }

    #[test]
    fn persistent_failure_leaves_only_rows_written_after_recovery() {
        let memory = Memory::new(true);
        memory
            .csv
            .write_row(first_scan(), &healthy_with_two_replicas());

        memory.accept_bytes(25);
        for _ in 0..500 {
            memory
                .csv
                .write_row(first_scan(), &designated_split_brain());
        }
        assert_eq!(memory.failure().as_deref(), Some(DISK_FULL));

        memory.recover();
        memory
            .csv
            .write_row(second_scan(), &undesignated_split_brain());

        let content = memory.content();
        let clusters: Vec<(String, String)> = ::csv::Reader::from_reader(content.as_bytes())
            .records()
            .map(|record| {
                let record = record.expect("every record has the header's field count");
                (record[0].to_owned(), record[2].to_owned())
            })
            .collect();
        assert_eq!(
            clusters,
            [
                (FIRST_SCAN.to_owned(), "dev-pg-app001".to_owned()),
                (SECOND_SCAN.to_owned(), "dev-pg-app003".to_owned()),
            ]
        );
    }

    #[test]
    fn fragment_is_ended_by_a_line_break_when_the_sink_cannot_rewind() {
        let memory = Memory::new(false);

        memory.accept_bytes(10);
        memory
            .csv
            .write_row(first_scan(), &healthy_with_two_replicas());
        assert_eq!(memory.failure().as_deref(), Some(DISK_FULL));

        memory.recover();
        memory
            .csv
            .write_row(second_scan(), &healthy_with_two_replicas());
        memory
            .csv
            .write_row(second_scan(), &healthy_with_two_replicas());

        assert_eq!(
            memory.content(),
            format!(
                "{HEADER_LINE}2026-01-02\n{HEALTHY_LINE_SECOND_SCAN}{HEALTHY_LINE_SECOND_SCAN}"
            )
        );
    }

    #[test]
    fn file_rewind_discards_the_tail_and_appends_from_there() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scan.csv");
        let mut file = File::create(&path).unwrap();

        file.append(b"complete\n").unwrap();
        file.append(b"torn frag").unwrap();
        file.rewind_to(9).unwrap();
        file.append(b"next\n").unwrap();

        assert_eq!(std::fs::read_to_string(&path).unwrap(), "complete\nnext\n");
    }
}
