//! What `hsctl` prints (spec/19-administration.md §23.6): tables for
//! people, made from the cluster API's answers. `--json` prints the
//! answers themselves, in the proto JSON form `curl` also gets.

pub mod dedup;
pub mod help;

use hyperstor_api::proto::hyperstor::v1 as pb;
use std::fmt::Write;

pub fn health_str(h: pb::Health) -> &'static str {
    match h {
        pb::Health::HEALTH_OK => "ok",
        pb::Health::HEALTH_WARN => "warn",
        pb::Health::HEALTH_ERROR => "error",
        _ => "unknown",
    }
}

fn health_of(v: &buffa::EnumValue<pb::Health>) -> pb::Health {
    v.as_known().unwrap_or(pb::Health::HEALTH_UNSPECIFIED)
}

/// Whether the cluster reported itself healthy.
pub fn is_ok(s: &pb::GetStatusResponse) -> bool {
    health_of(&s.health) == pb::Health::HEALTH_OK
}

/// `hsctl status`.
pub fn status_text(s: &pb::GetStatusResponse) -> String {
    let mut o = String::new();
    let _ = writeln!(o, "cluster {}, map epoch {}", s.cluster_id, s.epoch);
    let _ = writeln!(o, "health  {}", health_str(health_of(&s.health)));
    for r in &s.reasons {
        let _ = writeln!(o, "  {:<5} {}", health_str(health_of(&r.level)), r.text);
    }
    let devices: Vec<&pb::Device> = s.nodes.iter().flat_map(|n| &n.devices).collect();
    let _ = writeln!(
        o,
        "nodes   {} up of {}; devices {} in of {}",
        s.nodes.iter().filter(|n| n.up).count(),
        s.nodes.len(),
        devices.iter().filter(|d| d.up_in).count(),
        devices.len()
    );
    let _ = writeln!(o, "space   {}", space_text(&devices));
    o.push_str(&pools_text(s));
    o
}

/// Raw space over the devices in placement, from their reports to the
/// leader (D156): what is free before copies or erasure coding, which
/// `pools` then gives per pool.
fn space_text(devices: &[&pb::Device]) -> String {
    let (mut free, mut total, mut missing) = (0u64, 0u64, 0usize);
    for d in devices.iter().filter(|d| d.up_in) {
        match (d.free_bytes, d.total_bytes) {
            (Some(f), Some(t)) => {
                free += f;
                total += t;
            }
            _ => missing += 1,
        }
    }
    if total == 0 {
        return "- (devices report their space to the leader)".into();
    }
    let mut t = format!(
        "{} free of {} raw ({:.0}% used)",
        gib(Some(free)),
        gib(Some(total)),
        (total - free) as f64 * 100.0 / total as f64
    );
    if missing > 0 {
        let _ = write!(t, "; {missing} device(s) not reported");
    }
    t
}

/// `hsctl pools`.
/// Bytes in GiB with a decimal, or `-` when not reported (D156).
fn gib(b: Option<u64>) -> String {
    b.map_or("-".into(), |b| {
        format!("{:.1}G", b as f64 / (1u64 << 30) as f64)
    })
}

/// Bytes in the largest binary unit that leaves at least 1, with a
/// decimal above bytes: `512 B`, `1.5 MiB`.
pub fn bytes_text(b: u64) -> String {
    const UNITS: [&str; 5] = ["KiB", "MiB", "GiB", "TiB", "PiB"];
    if b < 1024 {
        return format!("{b} B");
    }
    let mut v = b as f64 / 1024.0;
    let mut u = 0;
    while v >= 1024.0 && u + 1 < UNITS.len() {
        v /= 1024.0;
        u += 1;
    }
    format!("{v:.1} {}", UNITS[u])
}

/// Dedup's savings in a pool (D555, 34-dedup.md §37.10.5), as its last
/// sweep that measured them found them: `None` until one did.
fn dedup_saved(p: &pb::Pool) -> Option<String> {
    let (r, c) = (p.dedup_referenced_bytes?, p.dedup_content_bytes?);
    Some(format!(
        "saved {} ({} referenced in {} of content objects) at sweep {}",
        bytes_text(r.saturating_sub(c)),
        bytes_text(r),
        bytes_text(c),
        p.dedup_sweep.unwrap_or_default()
    ))
}

/// What dedup's passes still have to read in a pool (D589): `None` where
/// the cluster doesn't say.
fn dedup_backlog(p: &pb::Pool) -> Option<String> {
    let bytes = p.dedup_backlog_bytes?;
    if bytes == 0 {
        return Some("dedup caught up: no cold data left to read this round".into());
    }
    let mut t = format!("dedup catching up: {} to read", bytes_text(bytes));
    if let (Some(r), Some(s)) = (p.dedup_backlog_rate, p.dedup_backlog_secs) {
        t.push_str(&format!(
            ", about {} left at {}/s",
            left_text(s),
            bytes_text(r)
        ));
    }
    if let Some(at) = p.dedup_backlog_since {
        t.push_str(&format!(", since {}", utc(at)));
    }
    Some(t)
}

/// A time left, in its two largest units: `45 s`, `12 min`, `3 h 5 min`,
/// `2 d 4 h`. An estimate, so minutes are rounded up.
fn left_text(secs: u64) -> String {
    let m = secs.div_ceil(60);
    match (secs, m) {
        (0..60, _) => format!("{secs} s"),
        (_, 0..60) => format!("{m} min"),
        (_, 60..1440) => format!("{} h {} min", m / 60, m % 60),
        _ => format!("{} d {} h", m / 1440, m % 1440 / 60),
    }
}

/// A device's space after a removal: used of total, and the share.
pub fn fill_text(used: u64, total: u64) -> String {
    format!(
        "{} of {} used ({:.0}%)",
        gib(Some(used)),
        gib(Some(total)),
        used as f64 * 100.0 / total.max(1) as f64
    )
}

pub fn pools_text(s: &pb::GetStatusResponse) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{:<4} {:<12} {:<10} {:>4} {:>3} {:>5} {:>6} {:>6} {:>8} {:>9} {:>8} {:>10} {:>10} CLASSES",
        "POOL",
        "NAME",
        "KIND",
        "SIZE",
        "MIN",
        "PGS",
        "CHUNK",
        "CLEAN",
        "DEGRADED",
        "BACKFILL",
        "INACTIVE",
        "FREE",
        "TOTAL"
    );
    // Usable space (D156): `-` until every device has reported.
    let mut mixed = false;
    for p in &s.pools {
        // Every device, or the pool's classes (D164), then the devices
        // added and removed (`+D`, `-D`, D180); `!` when they mix hard
        // disks and flash (D172).
        mixed |= p.mixed_kinds;
        let mut classes = if p.classes.is_empty() {
            "any".to_string()
        } else {
            p.classes.join(",")
        };
        for d in &p.added_devices {
            let _ = write!(classes, "+{d}");
        }
        for d in &p.removed_devices {
            let _ = write!(classes, "-{d}");
        }
        if p.mixed_kinds {
            classes.push('!');
        }
        // Nearfull or full, and the device that made it so (D27).
        if !p.fullness.is_empty() && p.fullness != "ok" {
            let _ = write!(classes, "  {}", p.fullness);
            if let Some(d) = p.fullest_device {
                let _ = write!(classes, " (device {d})");
            }
        }
        let _ = writeln!(
            o,
            "{:<4} {:<12} {:<10} {:>4} {:>3} {:>5} {:>5}K {:>6} {:>8} {:>9} {:>8} {:>10} {:>10} {}",
            p.id,
            p.name,
            p.kind,
            p.size,
            p.min_size,
            p.pg_count,
            p.chunk_size >> 10,
            p.pgs.clean,
            p.pgs.degraded,
            p.pgs.backfilling,
            p.pgs.inactive,
            gib(p.free_bytes),
            gib(p.total_bytes),
            classes
        );
    }
    if mixed {
        let _ = writeln!(
            o,
            "! classes hold hard disks and flash (set with --force): writes wait for the slowest copy"
        );
    }
    // Splits (D173, D187), and the autoscaler (D184; not for .meta).
    for p in &s.pools {
        if !p.autoscale && p.id != 0 {
            let _ = writeln!(o, "pool {}: autoscale off", p.id);
        }
        if p.capabilities {
            let _ = writeln!(o, "pool {}: requires capabilities", p.id);
        }
        // Dedup on (34-dedup.md §37.10.7, D503), with its cold-after, and
        // its round and rate where they aren't the defaults (D546).
        if let Some(c) = p.dedup_cold_after {
            let mut line = format!("pool {}: dedup on, cold after {c} s", p.id);
            if let Some(h) = p.dedup_every_hours.filter(|h| *h != 24) {
                line.push_str(&format!(", read again every {h} h"));
            }
            if let Some(r) = p.dedup_rate_mib.filter(|r| *r != 64) {
                line.push_str(&format!(", at {r} MiB/s a device"));
            }
            if let Some(saved) = dedup_saved(p) {
                line.push_str(&format!(", {saved}"));
            }
            let _ = writeln!(o, "{line}");
            if let Some(b) = dedup_backlog(p) {
                let _ = writeln!(o, "pool {}: {b}", p.id);
            }
        } else if let Some(saved) = dedup_saved(p).filter(|_| p.dedup_content_bytes > Some(0)) {
            // Dedup off with content left: references read as before, and
            // sweeps free what nothing names (D555), at the rate the pool
            // kept (D570).
            let mut line = format!("pool {}: dedup off", p.id);
            if let Some(r) = p.dedup_rate_mib.filter(|r| *r != 64) {
                line.push_str(&format!(", sweeps at {r} MiB/s a device"));
            }
            let _ = writeln!(o, "{line}, {saved}");
        }
        // A cache pool's grace other than the default, 60 s (D189).
        if p.kind == "cache" && p.cache_grace != 60 {
            let _ = writeln!(
                o,
                "pool {}: cache PGs wait {} s for a down member",
                p.id, p.cache_grace
            );
        }
        if p.splitting {
            let _ = writeln!(
                o,
                "pool {} splitting to {} PGs: {} of {} split",
                p.id,
                p.pg_count * 2,
                p.split_done,
                p.pg_count
            );
        } else if p.placement_count != 0 && p.placement_count < p.pg_count {
            let _ = writeln!(
                o,
                "pool {}: its {} PGs are placed as {}: the new ones are on their parents' devices",
                p.id, p.pg_count, p.placement_count
            );
        }
    }
    o
}

/// `hsctl nodes`: each node and its devices.
pub fn nodes_text(s: &pb::GetStatusResponse) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{:<5} {:<16} {:<5} {:<5} {:<7} {:<22} {:<8} {:<12} {:>10} {:>10} {:<6} STATE",
        "NODE",
        "HOST",
        "RACK",
        "UP",
        "DEVICE",
        "ADDRESS",
        "WEIGHT",
        "CLASS",
        "FREE",
        "TOTAL",
        "FORMAT"
    );
    let mut fixed = false;
    let mut class_set = false;
    let mut asked = false;
    let mut tree_asked = false;
    for n in &s.nodes {
        for d in &n.devices {
            // In TiB from the device's capacity, unless set (D158).
            fixed |= d.weight_fixed;
            let weight = format!("{:.4}{}", d.weight, if d.weight_fixed { "*" } else { "" });
            // The device's kind, unless set (D178).
            class_set |= d.class_fixed;
            let class = format!("{}{}", d.class, if d.class_fixed { "+" } else { "" });
            // Its shard format, as reported to the leader (blank on
            // another member), and whether it is to convert (D274).
            asked |= d.upgrade_asked;
            tree_asked |= d.tree_asked;
            let format = format!(
                "{}{}",
                d.format.map(|f| f.to_string()).unwrap_or_default(),
                if d.tree_asked {
                    ">6"
                } else if d.upgrade_asked {
                    ">2"
                } else {
                    ""
                }
            );
            let _ = writeln!(
                o,
                "{:<5} {:<16} {:<5} {:<5} {:<7} {:<22} {:<8} {:<12} {:>10} {:>10} {:<6} {}",
                n.id,
                // Its host name, once its node has reported it (D348).
                n.host,
                n.rack,
                if n.up { "yes" } else { "no" },
                d.id,
                d.addr,
                weight,
                class,
                gib(d.free_bytes),
                gib(d.total_bytes),
                format,
                // And how full, past a threshold (D27, D182).
                match d.fullness.as_str() {
                    "" | "ok" => (if d.up_in { "in" } else { "out" }).to_string(),
                    f => format!("{} {f}", if d.up_in { "in" } else { "out" }),
                }
            );
        }
    }
    if fixed {
        let _ = writeln!(
            o,
            "* weight set with hsctl weight; the others follow capacity"
        );
    }
    if class_set {
        let _ = writeln!(
            o,
            "+ class set with hsctl device class; the others are their kind"
        );
    }
    if asked {
        let _ = writeln!(
            o,
            ">2 converts to format 2 (v0.0.8) at its node's next start (hsctl device upgrade)"
        );
    }
    if tree_asked {
        let _ = writeln!(
            o,
            ">6 converts to the on-device index at its node's next start (hsctl device upgrade --index tree)"
        );
    }
    o
}

/// `hsctl pgs`: acting and up sets.
pub fn pgs_text(r: &pb::ListPgsResponse) -> String {
    let set = |v: &[u32]| {
        let parts: Vec<String> = v
            .iter()
            .map(|d| {
                if *d == u32::MAX {
                    "-".to_string()
                } else {
                    d.to_string()
                }
            })
            .collect();
        format!("[{}]", parts.join(","))
    };
    let mut o = String::new();
    let _ = writeln!(o, "{:<10} {:>6}  {:<24} UP", "PG", "EPOCH", "ACTING");
    for pg in &r.pgs {
        let _ = writeln!(
            o,
            "{:<10} {:>6}  {:<24} {}",
            format!("{}.{}", pg.pool, pg.pg),
            pg.epoch,
            set(&pg.acting),
            set(&pg.up)
        );
    }
    o
}

/// A span of seconds in its largest whole unit: `45s`, `12m`, `5h`, `9d`.
pub fn span_text(secs: u64) -> String {
    match secs {
        s if s < 120 => format!("{s}s"),
        s if s < 2 * 3600 => format!("{}m", s / 60),
        s if s < 48 * 3600 => format!("{}h", s / 3600),
        s => format!("{}d", s / 86_400),
    }
}

/// `hsctl scrub status` (28-scrub.md §31.8): each pool's settings,
/// its oldest light and deep scrub, the PGs overdue, unchecked or damaged,
/// and what the last week's scrubs found.
pub fn scrub_status_text(r: &pb::GetScrubStatusResponse) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{:<6} {:<12} {:>5} {:>6} {:>5} {:>7} {:>7} {:>8} {:>10} {:>8} {:>13}",
        "POOL",
        "NAME",
        "PGS",
        "EVERY",
        "DEEP",
        "OLDEST",
        "DEEPEST",
        "OVERDUE",
        "UNCHECKED",
        "DAMAGED",
        "INCONSISTENT"
    );
    for p in &r.pools {
        let s = p.settings.as_option().cloned().unwrap_or_default();
        let every = if s.hours == 0 {
            "off".to_string()
        } else {
            format!("{}h", s.hours)
        };
        let _ = writeln!(
            o,
            "{:<6} {:<12} {:>5} {:>6} {:>5} {:>7} {:>7} {:>8} {:>10} {:>8} {:>13}",
            p.pool,
            p.name,
            p.pg_count,
            every,
            format!("1/{}", s.deep_every),
            span_text(p.oldest_light_secs),
            span_text(p.oldest_deep_secs),
            p.overdue,
            p.unchecked,
            p.damaged,
            p.inconsistent
        );
    }
    for p in &r.pools {
        let w = p.week.as_option().cloned().unwrap_or_default();
        let _ = writeln!(
            o,
            "pool {}, last 7 days: {} scrubs, {} objects compared, {} inconsistent, \
             {} repaired, {} unresolved, {} damaged, {} with holes ({} repaired), \
             {} skipped the hole check",
            p.name,
            w.scrubs,
            w.compared,
            w.inconsistent,
            w.repaired,
            w.unresolved,
            w.damaged,
            w.holes,
            w.holes_repaired,
            w.holes_skipped
        );
        if !p.overdue_pgs.is_empty() {
            let more = p.overdue as usize - p.overdue_pgs.len();
            let _ = writeln!(
                o,
                "pool {}: overdue {}{}",
                p.name,
                p.overdue_pgs.join(", "),
                if more > 0 {
                    format!(", and {more} more")
                } else {
                    String::new()
                }
            );
        }
    }
    o
}

/// What one scrub of a PG found, in words: `-` for nothing.
fn found_text(r: &pb::PgScrubReport) -> String {
    let mut f = Vec::new();
    for (n, what) in [
        (r.inconsistent, "inconsistent"),
        (r.repaired, "repaired"),
        (r.unresolved, "unresolved"),
        (r.damaged, "damaged"),
        (r.holes, "with holes"),
        (r.holes_repaired, "holes repaired"),
    ] {
        if n > 0 {
            f.push(format!("{n} {what}"));
        }
    }
    if !r.holes_skipped.is_empty() {
        f.push("holes not checked".into());
    }
    if f.is_empty() {
        "-".into()
    } else {
        f.join(", ")
    }
}

/// `hsctl scrub pgs` (28-scrub.md §31.8): each PG's last light and
/// deep scrub, what the last found, and whether it is overdue; and the
/// last scrub that found something, when a later one found nothing
/// (#546). `now` in Unix seconds.
pub fn pg_scrubs_text(pool: u32, r: &pb::ListPgScrubsResponse, now: u64) -> String {
    let ago = |s: &pb::PgScrubReport| format!("{} ago", span_text(now.saturating_sub(s.at)));
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{:<10} {:>10} {:>10}  {:<8} FOUND",
        "PG", "LIGHT", "DEEP", "OVERDUE"
    );
    for pg in &r.pgs {
        let light = pg.light.as_option();
        let deep = pg.deep.as_option();
        // The newer of the two found what is there now.
        let last = match (light, deep) {
            (Some(l), Some(d)) => Some(if d.at >= l.at { d } else { l }),
            (l, d) => l.or(d),
        };
        let mut found = last.map_or("-".to_string(), found_text);
        if pg.skipped >= 2 {
            found = format!("{found} (holes unchecked {} times running)", pg.skipped);
        }
        // An earlier scrub's finding that later ones no longer show (#546).
        if let Some(f) = pg.finding.as_option()
            && last.is_none_or(|l| l.at != f.at)
        {
            found = format!(
                "{found}; earlier, {} scrub {}: {}",
                if f.deep { "deep" } else { "light" },
                ago(f),
                found_text(f)
            );
        }
        let _ = writeln!(
            o,
            "{:<10} {:>10} {:>10}  {:<8} {}",
            format!("{pool}.{}", pg.pg),
            light.map_or("never".to_string(), ago),
            deep.map_or("never".to_string(), ago),
            if pg.overdue.is_empty() {
                "-"
            } else {
                &pg.overdue
            },
            found
        );
    }
    o
}

/// `hsctl pg objects` (#535): the members, then a row per object with
/// each member's copy, `*` before a row whose copies differ; a volume
/// chunk shows its volume and byte offset.
pub fn pg_objects_text(pool: u32, pg: u32, r: &pb::ListPgObjectsResponse) -> String {
    let mut o = String::new();
    let devices: Vec<String> = r.devices.iter().map(|d| d.to_string()).collect();
    let _ = writeln!(
        o,
        "PG {pool}.{pg}, map epoch {}: devices {} (primary first); {} object(s), {} differing",
        r.map_epoch,
        devices.join(", "),
        r.objects,
        r.differing
    );
    for e in &r.errors {
        let _ = writeln!(o, "device {} didn't answer: {}", e.device, e.message);
    }
    for row in &r.rows {
        let what = match row.chunk.as_option() {
            Some(c) => {
                let vols: Vec<String> = c
                    .volumes
                    .iter()
                    .map(|v| {
                        if v.name.is_empty() {
                            v.id.clone()
                        } else {
                            format!("{} ({})", v.name, v.id)
                        }
                    })
                    .collect();
                format!(
                    "volume {} chunk {} at {}",
                    if vols.is_empty() {
                        format!("lineage {}", c.lineage)
                    } else {
                        vols.join(", ")
                    },
                    c.chunk,
                    c.offset
                )
            }
            None => format!("namespace {} name {}", row.namespace, row.name),
        };
        let _ = writeln!(
            o,
            "{} {what}, version {}",
            if row.differ { "*" } else { " " },
            row.version
        );
        for c in &row.copies {
            let state = match c.state.as_known() {
                Some(pb::CopyState::COPY_STATE_PRESENT) => format!("digest {}", c.digest),
                Some(pb::CopyState::COPY_STATE_MISSING) => "missing".into(),
                Some(pb::CopyState::COPY_STATE_DAMAGED) => "damaged".into(),
                _ => "unknown".into(),
            };
            let blocks = c.blocks.map_or(String::new(), |b| format!(", {b} blocks"));
            let _ = writeln!(o, "    device {}: {state}{blocks}", c.device);
        }
    }
    if (r.rows.len() as u32) < r.matched {
        let _ = writeln!(
            o,
            "{} of {} rows shown; --offset and --limit show others",
            r.rows.len(),
            r.matched
        );
    }
    o
}

/// `hsctl pg-grid`: a character per PG, 64 to a line, each line
/// led by its first PG (D154); with usage (D155), a second grid of digits,
/// 0 for the emptiest level to 9 for the fullest.
pub fn pg_grid_text(pool: u32, r: &pb::GetPgGridResponse) -> String {
    let mut o = format!(
        "pool {pool}, map epoch {}: . clean  d degraded  b backfilling  X inactive\n",
        r.epoch
    );
    for (i, row) in r.states.chunks(64).enumerate() {
        let cells: String = row
            .iter()
            .map(|s| match *s {
                1 => '.',
                2 => 'd',
                3 => 'b',
                4 => 'X',
                _ => '?',
            })
            .collect();
        let _ = writeln!(o, "{:>6}  {cells}", i * 64);
    }
    if !r.usage.is_empty() {
        let _ = writeln!(
            o,
            "usage as a share of the fullest PG, {} bytes: 0 least to 9 most  ? not reported",
            r.max_bytes
        );
        for (i, row) in r.usage.chunks(64).enumerate() {
            let cells: String = row
                .iter()
                .map(|&l| match l {
                    0 => '?',
                    l => char::from(b'0' + ((l as u32 - 1) * 10 / 255) as u8),
                })
                .collect();
            let _ = writeln!(o, "{:>6}  {cells}", i * 64);
        }
    }
    o
}

/// `hsctl pg-grid --heat read|write` (D219): a digit per PG for
/// its requests per second, 1 for the quietest PG that served any to 9
/// for the busiest, linear; `.` for none.
pub fn pg_heat_text(pool: u32, write: bool, r: &pb::GetPgHeatResponse) -> String {
    let ops = if write { &r.write_ops } else { &r.read_ops };
    let max = ops.iter().copied().fold(0f32, f32::max);
    let total: f32 = ops.iter().sum();
    let mut o = format!(
        "pool {pool}, {} per PG on its primary: 1 least to 9 most (the busiest {max:.0}/s, all {total:.0}/s)  . none\n",
        if write { "writes" } else { "reads" },
    );
    for (i, row) in ops.chunks(64).enumerate() {
        let cells: String = row
            .iter()
            .map(|&x| {
                if x <= 0.0 || max <= 0.0 {
                    '.'
                } else {
                    char::from(b'1' + ((x / max * 8.0).round() as u8).min(8))
                }
            })
            .collect();
        let _ = writeln!(o, "{:>6}  {cells}", i * 64);
    }
    if !r.top.is_empty() {
        o.push_str(&volume_heat_text(&r.top));
    }
    o
}

/// Volumes by their load: requests and MiB per second.
pub fn volume_heat_text(v: &[pb::VolumeHeat]) -> String {
    let mut o = format!(
        "{:<32}  {:<20} {:>4} {:>10} {:>8}\n",
        "ID", "NAME", "POOL", "REQUESTS/S", "MIB/S"
    );
    for x in v {
        let _ = writeln!(
            o,
            "{:<32}  {:<20} {:>4} {:>10.0} {:>8.1}",
            if x.id.is_empty() { "-" } else { &x.id },
            x.name,
            x.pool,
            x.ops,
            x.bytes / f32::from(1u16 << 10) / 1024.0
        );
    }
    o
}

/// The time under which a share `q` of I/Os completed, from bucket counts
/// (under 16, 32, ... 65536 µs, then slower: `max`).
pub fn quantile_us(buckets: &[u32], max: u32, q: f64) -> u32 {
    const B: [u32; 13] = [
        16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536,
    ];
    let n: u64 = buckets.iter().map(|x| u64::from(*x)).sum();
    if n == 0 {
        return 0;
    }
    let want = ((n as f64) * q).ceil().max(1.0) as u64;
    let mut seen = 0;
    for (i, c) in buckets.iter().enumerate() {
        seen += u64::from(*c);
        if seen >= want {
            return B.get(i).copied().unwrap_or(max).min(max.max(1));
        }
    }
    max
}

/// A device's last `n` samples merged: requests/s, bytes/s, the reads' and
/// commits' p99 and most in flight.
fn last(d: &pb::DevicePerf, n: usize) -> (f32, f32, f32, u32, u32, u32) {
    let s: Vec<&pb::PerfSample> = d.samples.iter().rev().take(n).collect();
    if s.is_empty() {
        return (0.0, 0.0, 0.0, 0, 0, 0);
    }
    let k = s.len() as f32;
    let avg = |f: &dyn Fn(&pb::PerfSample) -> f32| s.iter().map(|x| f(x)).sum::<f32>() / k;
    let merge = |f: &dyn Fn(&pb::PerfSample) -> Option<&pb::ServiceTime>| {
        let mut b = vec![0u32; 14];
        let mut max = 0;
        for x in &s {
            if let Some(t) = f(x) {
                for (a, c) in b.iter_mut().zip(&t.buckets) {
                    *a += c;
                }
                max = max.max(t.max_us);
            }
        }
        quantile_us(&b, max, 0.99)
    };
    (
        avg(&|x| x.read_ops),
        avg(&|x| x.write_ops),
        avg(&|x| x.read_bytes + x.write_bytes),
        merge(&|x| x.reads.as_option()),
        merge(&|x| x.commits.as_option()),
        s.iter().map(|x| x.inflight_max).max().unwrap_or(0),
    )
}

fn us(v: u32) -> String {
    if v == 0 {
        "-".into()
    } else if v >= 1000 {
        format!("{:.1}ms", f64::from(v) / 1000.0)
    } else {
        format!("{v}us")
    }
}

/// `hsctl perf`: each device over the last minute.
pub fn perf_text(r: &pb::ListDevicePerfResponse) -> String {
    let mut o = format!(
        "{:<6} {:>4} {:<5} {:>8} {:>8} {:>7} {:>9} {:>9} {:>8} {:>6} {:>5}\n",
        "DEVICE",
        "NODE",
        "KIND",
        "READS/S",
        "WRITES/S",
        "MIB/S",
        "READ P99",
        "SYNC P99",
        "INFLIGHT",
        "TEMP",
        "WEAR"
    );
    for d in &r.devices {
        let (rd, wr, by, rp, cp, inf) = last(d, 12);
        let dr = d.drive.as_option();
        let temp = dr
            .and_then(|x| {
                x.temperature_c
                    .or(x.smart.as_option().map(|s| s.temperature_c))
            })
            .map_or("-".into(), |t| format!("{t:.0}C"));
        let wear = dr
            .and_then(|x| x.smart.as_option())
            .map_or("-".into(), |s| format!("{}%", s.percentage_used));
        let _ = writeln!(
            o,
            "{:<6} {:>4} {:<5} {:>8.0} {:>8.0} {:>7.1} {:>9} {:>9} {:>8} {:>6} {:>5}",
            d.device,
            d.node,
            d.kind,
            rd,
            wr,
            by / 1048576.0,
            us(rp),
            us(cp),
            inf,
            temp,
            wear
        );
    }
    o
}

/// `hsctl port list`: each node's ports, their roles, traffic and
/// the fabric reconciler's lease and weight (26-networks.md §29.8).
pub fn ports_text(r: &pb::ListPortsResponse) -> String {
    let mut o = format!(
        "{:>4} {:<12} {:<10} {:<5} {:>7} {:>9} {:>9} {:>9} {:<9} {:>8}  {}\n",
        "NODE",
        "PORT",
        "ROLE",
        "STATE",
        "GBIT/S",
        "TX MB/S",
        "RX MB/S",
        "OTHER",
        "LEASE",
        "WEIGHT",
        "ADDRESSES"
    );
    let mb = |b: u64| format!("{:.1}", b as f64 / 1e6);
    for p in &r.ports {
        let role = format!("{}{}", p.role, if p.role_set { "*" } else { "" });
        let state = match (p.reported, p.up) {
            (false, _) => "-",
            (true, true) => "up",
            (true, false) => "down",
        };
        let lease = match (p.lent, p.revoking_until_ms) {
            (true, 0) => "lent",
            (true, _) => "revoking",
            _ => "-",
        };
        let _ = writeln!(
            o,
            "{:>4} {:<12} {:<10} {:<5} {:>7} {:>9} {:>9} {:>9} {:<9} {:>8}  {}",
            p.node,
            p.name,
            role,
            state,
            p.speed_mbps / 1000,
            mb(p.tx_bytes_per_sec),
            mb(p.rx_bytes_per_sec),
            mb(p.other_bytes_per_sec),
            lease,
            if p.weight_mbs == 0 {
                "-".into()
            } else {
                format!("{:.1}G", f64::from(p.weight_mbs) / 1000.0)
            },
            p.addresses.join(",")
        );
    }
    o.push_str("* set by the operator; else storage where it carries an endpoint\n");
    o
}

/// `hsctl network list`: the cluster's networks (26-networks.md
/// §29.3, D284).
pub fn networks_text(nets: &[pb::Network]) -> String {
    let mut o = format!(
        "{:<16} {:<8} {:<8} {:<11} {:<3} {:<4} {:<3} {}\n",
        "NETWORK", "KIND", "TRUSTED", "TRANSPORTS", "SL", "DSCP", "PFC", "MATCH"
    );
    for n in nets {
        // A network's traffic class (D31): a service level on
        // InfiniBand, a DSCP value and a PFC priority on RoCE.
        let transports = n.transports.as_deref().filter(|t| !t.is_empty());
        let transports = transports.unwrap_or("tcp");
        let ib = transports.split(',').any(|t| t == "ib");
        let roce = transports.split(',').any(|t| t == "roce");
        let on_roce = |v: Option<u32>| match roce {
            true => v.unwrap_or(0).to_string(),
            false => "-".into(),
        };
        let _ = writeln!(
            o,
            "{:<16} {:<8} {:<8} {:<11} {:<3} {:<4} {:<3} {}",
            n.name,
            n.kind,
            if n.trusted { "yes" } else { "no" },
            transports,
            if ib {
                n.service_level.unwrap_or(0).to_string()
            } else {
                "-".into()
            },
            on_roce(n.dscp),
            on_roce(n.pfc_priority),
            n.matches
        );
    }
    if nets.is_empty() {
        o.push_str("no networks: storage uses devices' addresses\n");
    }
    o
}

/// `hsctl claim list`: the live claims on ports, and the lending
/// settings (26-networks.md §29.9, D205, D209).
pub fn claims_text(r: &pb::ListClaimsResponse) -> String {
    let mut o = format!("lending: {}", r.lending);
    for p in &r.port_lending {
        let _ = write!(o, ", port {}/{} {}", p.node, p.name, p.lending);
    }
    o.push('\n');
    if r.claims.is_empty() {
        o.push_str("no claims\n");
        return o;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let _ = writeln!(
        o,
        "{:>4} {:<12} {:<9} {:>8}  HOLDER",
        "NODE", "PORT", "MODE", "LAPSES"
    );
    for c in &r.claims {
        let _ = writeln!(
            o,
            "{:>4} {:<12} {:<9} {:>7}s  {}",
            c.node,
            c.name,
            if c.exclusive { "exclusive" } else { "shared" },
            c.expires_ms.saturating_sub(now) / 1000,
            c.holder
        );
    }
    o
}

/// `hsctl perf --device D`: its drive, then each 5-s window.
pub fn device_perf_text(d: &pb::DevicePerf) -> String {
    let mut o = format!("device {} on node {}, {}\n", d.device, d.node, d.kind);
    if let Some(x) = d.drive.as_option() {
        if !x.model.is_empty() {
            let _ = writeln!(o, "drive     {} (firmware {})", x.model, x.firmware);
        }
        if let (Some(w), Some(wm), Some(s), Some(sm)) = (
            x.link_width,
            x.link_width_max,
            x.link_speed,
            x.link_speed_max,
        ) {
            let _ = writeln!(
                o,
                "link      x{w} at {s:.1} GT/s (can do x{wm} at {sm:.1} GT/s)"
            );
        }
        if x.numa_node >= 0 {
            let _ = writeln!(
                o,
                "numa      drive on node {}, reactor on node {}",
                x.numa_node, x.reactor_numa_node
            );
        }
        let _ = writeln!(
            o,
            "cache     {}",
            if x.write_cache {
                "volatile write cache"
            } else {
                "no volatile write cache"
            }
        );
        match x.smart.as_option() {
            Some(s) => {
                let _ = writeln!(
                    o,
                    "smart     {:.0} C (warning {:.0}, critical {:.0}); {}% used, spare {}% (threshold {}%); {} media errors; critical warning {:#04x}",
                    s.temperature_c,
                    s.warning_threshold_c,
                    s.critical_threshold_c,
                    s.percentage_used,
                    s.available_spare,
                    s.spare_threshold,
                    s.media_errors,
                    s.critical_warning
                );
                let _ = writeln!(
                    o,
                    "          {:.1} TB written, {:.1} TB read, {} h powered on, {} unsafe shutdowns; throttled {} s and {} s",
                    s.bytes_written as f64 / 1e12,
                    s.bytes_read as f64 / 1e12,
                    s.power_on_hours,
                    s.unsafe_shutdowns,
                    s.throttle_seconds.first().copied().unwrap_or(0),
                    s.throttle_seconds.get(1).copied().unwrap_or(0)
                );
            }
            None if !x.smart_note.is_empty() => {
                let _ = writeln!(o, "smart     none: {}", x.smart_note);
            }
            None => {}
        }
        if let Some(t) = x.temperature_c {
            let _ = writeln!(o, "temp      {t:.1} C (hwmon)");
        }
    }
    let _ = writeln!(
        o,
        "{:<8} {:>8} {:>8} {:>7} {:>9} {:>9} {:>9} {:>9} {:>8}",
        "AGO",
        "READS/S",
        "WRITES/S",
        "MIB/S",
        "READ P50",
        "READ P99",
        "SYNC P50",
        "SYNC P99",
        "INFLIGHT"
    );
    let newest = d.samples.last().map_or(0, |x| x.unix_ms);
    for x in d.samples.iter().rev().take(24) {
        let (r, c) = (x.reads.as_option(), x.commits.as_option());
        let _ = writeln!(
            o,
            "{:<8} {:>8.0} {:>8.0} {:>7.1} {:>9} {:>9} {:>9} {:>9} {:>8}",
            format!("{}s", (newest - x.unix_ms) / 1000),
            x.read_ops,
            x.write_ops,
            (x.read_bytes + x.write_bytes) / 1048576.0,
            us(r.map_or(0, |t| t.p50_us)),
            us(r.map_or(0, |t| t.p99_us)),
            us(c.map_or(0, |t| t.p50_us)),
            us(c.map_or(0, |t| t.p99_us)),
            x.inflight_max
        );
    }
    o
}

/// `hsctl advise`: the Advisor's findings.
pub fn findings_text(r: &pb::ListFindingsResponse) -> String {
    if r.findings.is_empty() {
        return "nothing to suggest: no device, drive or volume stands out\n".into();
    }
    let mut o = String::new();
    for f in &r.findings {
        let _ = writeln!(
            o,
            "[{}] {}  ({}, rule {})",
            f.severity, f.title, f.subject, f.rule
        );
        let _ = writeln!(o, "    seen: {}", f.evidence);
        let _ = writeln!(o, "    do:   {}", f.action);
        if !f.command.is_empty() {
            let _ = writeln!(o, "    $ {}", f.command);
        }
    }
    o
}

/// A pool's volumes: id, name, size and state.
/// `s`, or "-" when empty.
fn dash(s: &str) -> &str {
    if s.is_empty() { "-" } else { s }
}

pub fn volumes_text(r: &pb::ListVolumesResponse) -> String {
    let mut out = format!(
        "{:<32}  {:<20} {:>14}  {:>14}  {:>14}  {:<8}  {:>6}  {:<12}  {:<20}  ATTACHED BY\n",
        "ID", "NAME", "SIZE", "HEAD", "SNAPSHOTS", "STATE", "TENANT", "REALM", "PROJECT"
    );
    // From the leader (D335); "-" from another member.
    let bytes = |known: bool, b: u64| if known { b.to_string() } else { "-".into() };
    for v in &r.volumes {
        out.push_str(&format!(
            "{:<32}  {:<20} {:>14}  {:>14}  {:>14}  {:<8}  {:>6}  {:<12}  {:<20}  {}\n",
            v.id,
            v.name,
            v.size,
            bytes(v.space_known, v.head_bytes),
            bytes(v.space_known, v.snapshot_bytes),
            v.state,
            // None (D258).
            if v.tenant == 0 {
                "-".to_string()
            } else {
                v.tenant.to_string()
            },
            // Named in lists (D286).
            dash(&v.realm),
            // `tenant/project` by names (D300).
            dash(&v.project_name),
            if v.attached_by.is_empty() {
                "-"
            } else {
                &v.attached_by
            }
        ));
    }
    out
}

/// The space volumes and filesystems use (D335, D560): per tenant, then
/// per project, in each pool, then the volumes; bytes are one copy, with
/// the pool's copies. A filesystem's head and snapshot-only bytes are its
/// `referenced` and `snapshots`.
pub fn volume_space_text(r: &pb::GetSpaceResponse) -> String {
    let mut out = String::new();
    if !r.complete {
        out.push_str(
            "(not every PG has reported to this leader yet, or its catalog of volumes and filesystems isn't read: counts are short)\n",
        );
    }
    let header = |what: &str| {
        format!(
            "{:>5} {:>6}  {:<32} {:>7} {:>11} {:>14} {:>14} {:>14} {:>14}\n",
            "POOL", "COPIES", what, "VOLUMES", "FILESYSTEMS", "HEAD", "SNAPSHOTS", "TRASH", "USED"
        )
    };
    let row = |name: &str, v: &pb::SpaceRow| {
        format!(
            "{:>5} {:>6}  {:<32} {:>7} {:>11} {:>14} {:>14} {:>14} {:>14}\n",
            v.pool,
            v.copies,
            dash(name),
            v.volumes,
            v.filesystems,
            v.head_bytes,
            v.snapshot_bytes,
            v.trash_bytes,
            v.used_bytes
        )
    };
    out.push_str(&header("TENANT"));
    for t in &r.tenants {
        out.push_str(&row(&t.tenant_name, t));
    }
    out.push('\n');
    out.push_str(&header("PROJECT"));
    for p in &r.projects {
        out.push_str(&row(&p.project_name, p));
    }
    out.push('\n');
    out.push_str(&format!(
        "{:<32}  {:<20} {:>5}  {:<8} {:>14} {:>14} {:>14}  PROJECT\n",
        "VOLUME", "NAME", "POOL", "STATE", "HEAD", "SNAPSHOTS", "USED"
    ));
    for v in &r.volumes {
        out.push_str(&format!(
            "{:<32}  {:<20} {:>5}  {:<8} {:>14} {:>14} {:>14}  {}\n",
            v.volume,
            v.name,
            v.pool,
            v.state,
            v.head_bytes,
            v.snapshot_bytes,
            v.used_bytes,
            dash(&v.project_name)
        ));
    }
    for u in &r.unattributed {
        out.push_str(&format!(
            "pool {}: {} bytes no volume or filesystem owns yet (a delete's last steps, or one newer than the leader's catalog)\n",
            u.pool, u.used_bytes
        ));
    }
    out
}

/// Snapshots: epoch, name, when taken (UTC), group and state; with `all`,
/// of every volume, each one's volume first.
pub fn snapshots_text(r: &pb::ListSnapshotsResponse, all: bool) -> String {
    let volume = |v: &str| match all {
        true => format!("{v:<32}  "),
        false => String::new(),
    };
    let mut out = format!(
        "{}{:>8}  {:<20} {:<16}  {:<32}  STATE\n",
        volume("VOLUME"),
        "EPOCH",
        "NAME",
        "TAKEN",
        "GROUP"
    );
    for s in &r.snapshots {
        out.push_str(&format!(
            "{}{:>8}  {:<20} {:<16}  {:<32}  {}\n",
            volume(&s.volume),
            s.epoch,
            s.name,
            match s.taken_unix {
                0 => "-".into(),
                t => utc(t),
            },
            if s.group.is_empty() { "-" } else { &s.group },
            s.state
        ));
    }
    out
}

pub use hyperstor_api::reason_of;

/// Every RPC of `hyperstor.v1` and the `hsctl` command that calls
/// it (04-decisions.md D55): a test fails when the protos have an RPC this
/// table lacks, so the CLI never falls behind the API.
pub const COMMANDS: &[(&str, &str)] = &[
    ("ClusterService.GetStatus", "status, nodes, pools"),
    ("ClusterService.ListPgs", "pgs"),
    ("ClusterService.GetPgGrid", "pg-grid"),
    ("ClusterService.GetPgHeat", "pg-grid --heat"),
    ("ClusterService.ListDevicePerf", "perf"),
    ("ClusterService.ListTopVolumes", "top-volumes"),
    ("ClusterService.ListFindings", "advise"),
    ("ClusterService.SetDeviceIn", "out, in"),
    ("ClusterService.SetDeviceWeight", "weight"),
    ("ClusterService.SetFullRatios", "full-ratios"),
    ("ClusterService.ListKvHolds", "kv holds"),
    ("ClusterService.SetKvHold", "kv hold"),
    ("ClusterService.ReleaseKvHold", "kv release"),
    ("ClusterService.AddDevice", "device add"),
    ("ClusterService.RemoveDevice", "device remove"),
    ("ClusterService.PromotePgs", "pg promote"),
    ("ClusterService.ListPgObjects", "pg objects"),
    ("ClusterService.SetDeviceClass", "device class"),
    ("ClusterService.UpgradeDevices", "device upgrade"),
    ("ClusterService.SetEndpoints", "device endpoints"),
    ("ClusterService.SetNetwork", "network set, network remove"),
    ("ClusterService.ListPorts", "port list"),
    ("ClusterService.GetDataTls", "data-tls status"),
    ("ClusterService.SetPortRole", "port role"),
    ("ClusterService.SetLending", "port lending"),
    ("ClusterService.SetDataTls", "data-tls set"),
    ("ClusterService.ClaimPort", "claim port"),
    ("ClusterService.RenewClaim", "claim renew"),
    ("ClusterService.ReleaseClaim", "claim release"),
    ("ClusterService.ListClaims", "claim list"),
    ("ClusterService.CreatePool", "pool create"),
    ("ClusterService.SetPool", "pool set"),
    ("ClusterService.UndoDedup", "pool dedup undo"),
    ("ClusterService.StartDedupSweep", "pool dedup sweep"),
    ("ClusterService.SetPoolCopies", "pool copies"),
    ("ClusterService.SetScrubSettings", "scrub set"),
    ("ClusterService.WeakenScrubSettings", "scrub set --reason"),
    ("ClusterService.GetScrubStatus", "scrub status"),
    ("ClusterService.ListPgScrubs", "scrub pgs"),
    ("ClusterService.StartScrub", "scrub start"),
    (
        "ClusterService.SetPoolDevice",
        "pool add-device, pool remove-device",
    ),
    ("ClusterService.DeletePool", "pool delete"),
    ("ClusterService.ListVolumes", "volumes"),
    ("ClusterService.GetSpace", "space"),
    ("ClusterService.CreateVolume", "create-volume"),
    ("ClusterService.DeleteVolume", "delete-volume"),
    ("ClusterService.ExpandVolume", "expand-volume"),
    ("ClusterService.ListSnapshots", "snapshot list"),
    ("ClusterService.CreateSnapshot", "snapshot create"),
    ("ClusterService.DeleteSnapshot", "snapshot delete"),
    ("ClusterService.CloneVolume", "clone-volume"),
    ("ClusterService.RollbackVolume", "rollback-volume"),
    ("ClusterService.FlattenVolume", "flatten-volume"),
    ("ClusterService.CopyVolume", "copy-volume"),
    ("ClusterService.MoveVolume", "move-volume"),
    ("ClusterService.CreateGroupSnapshot", "snapshot group"),
    (
        "ClusterService.DeleteGroupSnapshot",
        "snapshot group-delete",
    ),
    ("TokenService.CreateToken", "token create"),
    ("TokenService.ListTokens", "token list"),
    ("TokenService.RevokeToken", "token revoke"),
    // Called by hyperstor-install, which joins the host it runs on.
    ("TokenService.Join", "hyperstor-install install --join"),
    // Also by hyperstor-install's daily run, for the host's own.
    ("CaService.RenewCertificate", "cert renew"),
    (
        "CaService.IssueHostCertificate",
        "hyperstor-install install --vhost",
    ),
    ("CaService.ListCertificates", "cert list"),
    ("CaService.RevokeCertificate", "cert revoke"),
    ("CaService.RevokeHost", "cert revoke --host"),
    // A member without the cluster key asks another (D162).
    ("CaService.GetClusterKey", "hyperstor-install install"),
    ("CaService.ListSealingKeys", "sealing-key list"),
    ("CaService.RotateSealingKey", "sealing-key rotate"),
    // Storage nodes fetch the keys they check sealed statements with
    // (D133, D363); no command reads a key's bytes.
    ("CaService.GetSealingKeys", "hyperstord"),
    ("NodeService.DrainNode", "drain"),
    ("MapService.GetMapBackup", "map backup"),
    ("MemberService.ListMembers", "member list"),
    ("MemberService.AddMember", "member add"),
    ("MemberService.RemoveMember", "member remove"),
    // hyperstor-mgmt's own rows: no command (people's state, D98).
    ("MgmtStoreService.GetRow", "hyperstor-mgmt"),
    ("MgmtStoreService.PutRow", "hyperstor-mgmt"),
    ("MgmtStoreService.DeleteRow", "hyperstor-mgmt"),
    ("MgmtStoreService.ListRows", "hyperstor-mgmt"),
    // The administrator's certificate, while no one is a security
    // administrator (§23.7).
    ("MgmtStoreService.IssueClaimCode", "security claim-code"),
    (
        "OperationService.GetOperation",
        "op get, op watch through hyperstor-mgmt",
    ),
    ("OperationService.ListOperations", "op list"),
    ("OperationService.WatchOperation", "op watch, --wait"),
    ("OperationService.CancelOperation", "op cancel"),
    ("AuditService.ListAudit", "audit list"),
    // hyperstor-mgmt's own records: no command.
    ("AuditService.AppendAudit", "hyperstor-mgmt"),
    ("AuditService.GetAuditSettings", "audit settings"),
    (
        "AuditService.SetAuditSettings",
        "audit settings --retention-days N",
    ),
    ("S3Service.CreateS3Key", "s3 key create"),
    ("S3Service.ListS3Keys", "s3 key list"),
    ("S3Service.RevokeS3Key", "s3 key revoke"),
    ("S3Service.SetS3Placement", "s3 placement set"),
    ("S3Service.DeleteS3Placement", "s3 placement delete"),
    ("S3Service.ListS3Placements", "s3 placement list"),
    ("S3Service.ListS3Buckets", "s3 bucket list"),
    ("S3Service.GetS3Bucket", "s3 bucket show"),
    ("S3Service.DeleteS3Bucket", "s3 bucket delete"),
    // The gateways' own call (D231): secrets, for s3 certificates only.
    ("S3Service.GetS3Gateway", "hyperstor-s3"),
    ("S3Service.PrepareBucket", "hyperstor-s3"),
    ("RealmService.CreateRealm", "realm create"),
    ("RealmService.ListRealms", "realm list"),
    ("RealmService.DeleteRealm", "realm delete"),
    ("RealmService.SetTenantRealm", "realm tenant"),
    ("RealmService.SetHostRealms", "realm host"),
    ("RealmService.SetClientRealms", "realm client"),
    ("RealmService.SetClientTokenRoles", "realm client-tokens"),
    ("RealmService.SetPoolRealms", "realm pool"),
    ("TenantService.CreateTenant", "tenant create"),
    ("TenantService.ListTenants", "tenant list"),
    ("TenantService.RenameTenant", "tenant rename"),
    ("TenantService.DeleteTenant", "tenant delete"),
    ("TenantService.CreateProject", "project create"),
    ("TenantService.RenameProject", "project rename"),
    ("TenantService.DeleteProject", "project delete"),
    ("TenantService.MoveProject", "project move"),
    ("DatasetService.ListDatasets", "dataset list, hsfs list"),
    (
        "DatasetService.GetDatasetProperties",
        "dataset get, hsfs get",
    ),
    ("DatasetService.SetDatasetProperty", "dataset set, hsfs set"),
    (
        "DatasetService.CreateFilesystem",
        "dataset create, hsfs create",
    ),
    (
        "DatasetService.DeleteFilesystem",
        "dataset destroy, hsfs destroy",
    ),
    (
        "DatasetService.CreateFilesystemSnapshot",
        "dataset snapshot, hsfs snapshot",
    ),
    (
        "DatasetService.ListFilesystemSnapshots",
        "dataset snapshots, hsfs snapshots",
    ),
    (
        "DatasetService.DeleteFilesystemSnapshot",
        "dataset snapshot-destroy, hsfs snapshot-destroy",
    ),
    (
        "DatasetService.RollbackFilesystem",
        "dataset rollback, hsfs rollback",
    ),
    (
        "DatasetService.CloneFilesystem",
        "dataset clone, hsfs clone",
    ),
    (
        "DatasetService.FlattenFilesystem",
        "dataset flatten, hsfs flatten",
    ),
    ("DatasetService.ListFsOwners", "fs-owner list"),
    ("DatasetService.CreateFsOwner", "fs-owner create"),
    ("DatasetService.ExtendFsOwner", "fs-owner extend"),
    ("DatasetService.DeleteFsOwner", "fs-owner delete"),
    (
        "DatasetService.InheritDatasetProperty",
        "dataset inherit, hsfs inherit",
    ),
    ("TrustService.CreateOffer", "admission offer"),
    ("TrustService.ListOffers", "admission list"),
    ("TrustService.RevokeOffer", "admission revoke"),
    (
        "TrustService.ListTrustedDirectories",
        "admission directories",
    ),
    ("TrustService.EndTrust", "admission end"),
    ("TrustService.SetOperator", "cluster set-operator"),
    ("TrustService.SetDirectoryStaleness", "admission staleness"),
    ("TrustService.DecideAdmission", "admission approve|reject"),
    ("TrustService.SetDirectoryAdmission", "admission directory"),
    // hyperstor-mgmt's own calls for directories (D306): no command.
    ("TrustService.GetTrustKey", "hyperstor-mgmt"),
    ("TrustService.RelayRedeem", "hyperstor-mgmt"),
    ("TrustService.RelayEnd", "hyperstor-mgmt"),
    ("TrustService.RelayAdmit", "hyperstor-mgmt"),
    ("TrustService.GetFeedWork", "hyperstor-mgmt"),
    ("TrustService.ApplyFeed", "hyperstor-mgmt"),
    ("TrustService.GetTrustReport", "hyperstor-mgmt"),
    ("TrustService.EndNoticed", "hyperstor-mgmt"),
    ("TrustService.GetLoginState", "hyperstor-mgmt"),
    ("TrustService.ResolvePerson", "hyperstor-mgmt"),
    ("TrashService.ListTrash", "trash list"),
    ("TrashService.RestoreFromTrash", "trash restore"),
    ("TrashService.PurgeFromTrash", "trash purge"),
    ("TrashService.GetTrashSettings", "trash settings"),
    (
        "TrashService.SetTrashSettings",
        "trash settings --grace S --on-full keep|purge",
    ),
];

/// `30s`, `30m`, `2h`, `7d` (or bare seconds): seconds.
pub fn parse_ago(s: &str) -> Option<u64> {
    let (n, unit) = match s.char_indices().find(|(_, c)| !c.is_ascii_digit()) {
        Some((i, _)) => (&s[..i], &s[i..]),
        None => (s, "s"),
    };
    let n: u64 = n.parse().ok()?;
    let mult = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => return None,
    };
    n.checked_mul(mult)
}

/// `audit list` as lines: time, principal, operation, target, result.
pub fn audit_text(r: &pb::ListAuditResponse) -> String {
    if r.records.is_empty() {
        return "No audit records.\n".into();
    }
    let mut t = String::new();
    for x in &r.records {
        let _ = writeln!(
            t,
            "{}.{:03}  {}  {}  {}  {}",
            utc(x.time_ms / 1000),
            x.time_ms % 1000,
            x.principal,
            x.op,
            x.target,
            x.result
        );
    }
    t
}

/// `trash list` as a table: what, which volume, name, pool, when it went,
/// when it's purged.
pub fn trash_text(r: &pb::ListTrashResponse) -> String {
    if r.items.is_empty() {
        return "The trash is empty.\n".into();
    }
    let mut t = format!(
        "{:<9} {:<32} {:>5} {:<16} {:>4} {:<12} {:<16} {:<16}\n",
        "KIND", "VOLUME", "EPOCH", "NAME", "POOL", "REALM", "TRASHED", "PURGED"
    );
    for i in &r.items {
        let epoch = if i.kind == "snapshot" {
            i.epoch.to_string()
        } else {
            "-".into()
        };
        t.push_str(&format!(
            "{:<9} {:<32} {:>5} {:<16} {:>4} {:<12} {:<16} {:<16}\n",
            i.kind,
            i.id,
            epoch,
            if i.name.is_empty() { "-" } else { &i.name },
            i.pool,
            dash(&i.realm),
            utc(i.trashed_unix),
            utc(i.purge_unix)
        ));
    }
    t
}

/// `Service.Rpc` for every RPC in the proto files' text.
pub fn rpcs_in(proto: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut service = "";
    for line in proto.lines().map(str::trim) {
        if let Some(rest) = line.strip_prefix("service ") {
            service = rest.split_whitespace().next().unwrap_or("");
        } else if let Some(rest) = line.strip_prefix("rpc ") {
            let name = rest.split('(').next().unwrap_or("").trim();
            out.push(format!("{service}.{name}"));
        }
    }
    out
}

/// A time as `YYYY-MM-DD HH:MM`, UTC.
pub fn utc(unix: u64) -> String {
    let days = (unix / 86400) as i64;
    let secs = unix % 86400;
    // Civil from days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}",
        secs / 3600,
        secs % 3600 / 60
    )
}

/// More entries behind than the leader keeps in its log (`log_keep_entries`):
/// such a member catches up from a snapshot (D281).
pub const MEMBER_BEHIND_ENTRIES: u64 = 1_000;
/// Twenty of the leader's heartbeats (50 ms) without an answer (D281).
pub const MEMBER_NO_REPLY_MS: u64 = 1_000;

/// A member's state in the leader's view (D281): "in step", "behind"
/// (more than [`MEMBER_BEHIND_ENTRIES`], or none matched yet), "no reply"
/// (none for [`MEMBER_NO_REPLY_MS`]); "-" in a list another member gave.
pub fn member_state(m: &pb::Member, members: &[pb::Member]) -> &'static str {
    let leaders_view = members.iter().any(|m| m.leader && m.matched.is_some());
    if !leaders_view {
        "-"
    } else if m.leader {
        "in step"
    } else if m.heard_ms.is_none_or(|h| h > MEMBER_NO_REPLY_MS) {
        "no reply"
    } else if m.behind.is_none_or(|b| b > MEMBER_BEHIND_ENTRIES) {
        "behind"
    } else {
        "in step"
    }
}

/// `hsctl member list`, and what `member add` and `remove` print.
pub fn members_text(members: &[pb::Member]) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{:<6} {:<8} {:<22} {:<22} {:<8} {:<9} API",
        "MEMBER", "ROLE", "RAFT", "MAP", "BEHIND", "STATE"
    );
    for m in members {
        let role = match (m.leader, m.voter) {
            (true, _) => "leader",
            (false, true) => "voter",
            (false, false) => "learner",
        };
        let api = if m.api_address.is_empty() {
            "-"
        } else {
            &m.api_address
        };
        let behind = m.behind.map_or("-".into(), |b| b.to_string());
        let _ = writeln!(
            o,
            "{:<6} {:<8} {:<22} {:<22} {:<8} {:<9} {api}",
            m.id,
            role,
            m.raft_address,
            m.map_address,
            behind,
            member_state(m, members)
        );
    }
    o
}

/// Where a call that only the leader serves goes, after the member asked
/// refused it as not the leader: the leader's API, from the member list,
/// or why it can't go there. `certs`: whether hsctl has
/// certificates for another member's API; `plain`: whether it asked over
/// plain HTTP, so the leader may be asked so too.
pub fn leader_api(members: &[pb::Member], certs: bool, plain: bool) -> Result<String, String> {
    let Some(l) = members.iter().find(|m| m.leader) else {
        return Err("no member leads now; run it again once one does".into());
    };
    if l.api_address.is_empty() {
        return Err(format!(
            "member {} leads, and hasn't recorded its API (older members): \
             run it on the leader's host",
            l.id
        ));
    }
    if !certs && !plain {
        return Err(format!(
            "the leader's API is at {}, and hsctl has no certificates \
             for it: run it on the leader's host, or with --api {} --tls DIR",
            l.api_address, l.api_address
        ));
    }
    Ok(l.api_address.clone())
}

/// `hsctl data-tls status`: the mode, and what it means.
/// What `cert revoke` says of the data path (D384), from the answer's
/// `data_path`.
pub fn revoked_data_path_text(on: &str) -> &'static str {
    match on {
        "nodes" => {
            "storage nodes and clients refuse it too: they hold the cluster map that lists it"
        }
        "off" => {
            "the data path checks no certificates: its TLS mode is off (hsctl data-tls status)"
        }
        "old_nodes" => {
            "storage nodes don't refuse it yet: one runs a build from before revocation lists, or hasn't said which it runs; the map service adds it to the cluster map once all do"
        }
        _ => {
            "the map service didn't say whether storage nodes hold it yet: it adds it to the cluster map within seconds"
        }
    }
}

pub fn data_tls_text(mode: &str) -> String {
    let what = match mode {
        "allow" => {
            "connections authenticate with the cluster's certificates where both ends can; others are still served"
        }
        "require" => "only authenticated connections are served",
        _ => "no connection on the storage network authenticates",
    };
    format!(
        "data path TLS: {}: {what}\n",
        if mode.is_empty() { "off" } else { mode }
    )
}

/// `hsctl data-tls status`: the mode, and in `allow` who storage
/// nodes serve without a certificate (30-data-path-tls.md §33.4).
pub fn data_tls_status_text(r: &pb::GetDataTlsResponse) -> String {
    let mut o = data_tls_text(&r.data_tls);
    if r.encrypt {
        o.push_str(if r.data_tls == "off" {
            "sessions would stay encrypted on networks not marked trusted, but nothing authenticates in mode off\n"
        } else {
            "sessions stay encrypted, by kernel TLS, on networks not marked trusted and on addresses on no network\n"
        });
    }
    if r.data_tls != "allow" {
        return o;
    }
    if !r.unauthenticated_known {
        o.push_str(
            "who connects without a certificate: only the map service's leader knows; ask it\n",
        );
        return o;
    }
    if r.unauthenticated.is_empty() {
        o.push_str("no address connected without a certificate in the last ten minutes: `require` would cut nobody off that storage nodes have seen\n");
        return o;
    }
    o.push_str(
        "connected without a certificate in the last ten minutes (`require` would cut them off):\n",
    );
    let _ = writeln!(o, "{:<40} {:>11}  NODES", "ADDRESS", "CONNECTIONS");
    for p in &r.unauthenticated {
        let nodes: Vec<String> = p.nodes.iter().map(|n| n.to_string()).collect();
        let _ = writeln!(
            o,
            "{:<40} {:>11}  {}",
            p.addr,
            p.connections,
            nodes.join(",")
        );
    }
    o
}

/// `--extent`: `GUEST:LEN`, or `GUEST:STORED:LEN` as a container's map is
/// written, as (guest, stored, len) with 0 for a stored start to pick.
pub fn parse_extent(s: &str) -> Option<(u32, u32, u32)> {
    let n: Vec<u32> = s
        .split(':')
        .map(|x| x.parse().ok())
        .collect::<Option<_>>()?;
    match n[..] {
        [guest, len] if len > 0 => Some((guest, 0, len)),
        [guest, stored, len] if stored > 0 && len > 0 => Some((guest, stored, len)),
        _ => None,
    }
}

/// `hsctl fs-owner list`, and an owner made or changed: a line per extent.
pub fn fs_owners_text(owners: &[pb::FsOwner]) -> String {
    if owners.is_empty() {
        return "no owners\n".to_string();
    }
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{:<24} {:<22} {:<22} {:<8} MADE (UTC)",
        "OWNER", "IDS IN ITS VMS", "STORED AS", "STATE"
    );
    let span = |a: u32, n: u32| format!("{a}-{}", u64::from(a) + u64::from(n).max(1) - 1);
    for w in owners {
        for (i, e) in w.extents.iter().enumerate() {
            let _ = writeln!(
                o,
                "{:<24} {:<22} {:<22} {:<8} {}",
                if i == 0 { w.name.as_str() } else { "" },
                span(e.guest, e.len),
                span(e.stored, e.len),
                match (i, w.deleted_unix) {
                    (0, 0) => "live",
                    (0, _) => "deleted",
                    _ => "",
                },
                if i == 0 {
                    utc(w.created_unix)
                } else {
                    String::new()
                },
            );
        }
    }
    o.lines()
        .fold(String::new(), |t, l| t + l.trim_end() + "\n")
}

/// `hsctl sealing-key list`.
pub fn sealing_keys_text(keys: &[pb::SealingKey]) -> String {
    let mut o = String::new();
    if keys.is_empty() {
        o.push_str("no sealing key yet: the first is made when a storage node asks, or by `sealing-key rotate`\n");
        return o;
    }
    let _ = writeln!(
        o,
        "{:<4} {:<6} {:<16}  {:<8} MADE BY",
        "ID", "NUMBER", "MADE (UTC)", "STATE"
    );
    for k in keys {
        let _ = writeln!(
            o,
            "{:<4} {:<6} {:<16}  {:<8} {}",
            k.id,
            k.seq,
            utc(k.created_unix),
            if k.current { "seals" } else { "opens" },
            k.created_by
        );
    }
    o
}

/// What `hsctl sealing-key rotate` prints.
pub fn sealing_rotated_text(keys: &[pb::SealingKey]) -> String {
    match keys {
        [] => "no sealing key\n".to_string(),
        [new] => format!("sealing key {} made: the cluster's first\n", new.id),
        [.., old, new] => format!(
            "sealing key {} made: it seals from now; key {} still opens what it sealed, until the next rotation\n",
            new.id, old.id
        ),
    }
}

/// `hsctl cert list`.
pub fn certs_text(r: &pb::ListCertificatesResponse) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{:<34} {:<36} {:<16}  {:<7} ISSUED TO",
        "SERIAL", "IDENTITY", "EXPIRES (UTC)", "STATE"
    );
    for c in &r.certificates {
        let _ = writeln!(
            o,
            "{:<34} {:<36} {:<16}  {:<7} {}",
            c.serial,
            c.identity,
            utc(c.not_after_unix),
            if c.revoked { "revoked" } else { "valid" },
            c.issued_by
        );
    }
    // Revoked serials the API didn't issue (the map service host's own).
    for x in r
        .revoked
        .iter()
        .filter(|x| !r.certificates.iter().any(|c| c.serial == x.serial))
    {
        let _ = writeln!(
            o,
            "{:<34} {:<36} {:<16}  revoked {}",
            x.serial,
            "-",
            utc(x.until_unix),
            x.revoked_by
        );
    }
    o
}

/// `hsctl cert show`: a certificate file's identity, serial and
/// expiry.
pub fn cert_text(pem: &str) -> Option<String> {
    let serial = hyperstor_pki::serial_in(pem)?;
    let who = hyperstor_pki::identity_in(pem).map_or("-".to_string(), |i| i.uri());
    let end = hyperstor_pki::not_after(pem).ok()?;
    let end = end
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    Some(format!(
        "identity {who}\nserial   {serial}\nexpires  {} (UTC)\n",
        utc(end)
    ))
}

/// `hsctl token list`.
/// S3's access keys (D231), without secrets.
pub fn s3_keys_text(r: &pb::ListS3KeysResponse) -> String {
    if r.keys.is_empty() {
        return "no S3 keys\n".into();
    }
    let mut o = format!(
        "{:<20}  {:>6}  {:<12}  {:<16}  {:<20}  {}\n",
        "KEY", "TENANT", "REALM", "CREATED (UTC)", "BY", "DESCRIPTION"
    );
    for k in &r.keys {
        let _ = writeln!(
            o,
            "{:<20}  {:>6}  {:<12}  {:<16}  {:<20}  {}",
            k.id,
            k.tenant,
            k.realm,
            utc(k.created_unix),
            k.created_by,
            k.description
        );
    }
    o
}

/// Realms, their tenants and pools (D248, D249).
/// `tenant list`: each tenant with its realm, glidex link and projects
/// (20-tenants.md §24.9).
pub fn tenants_text(r: &pb::ListTenantsResponse) -> String {
    let mut o = format!(
        "{:<20}  {:>6}  {:<12}  {:<24}  {}\n",
        "TENANT", "ID", "REALM", "PROJECTS", "GLIDEX"
    );
    for t in &r.tenants {
        let projects: Vec<String> = t.projects.iter().map(|p| p.name.clone()).collect();
        let glidex = if t.glidex_id.is_empty() {
            "-".to_string()
        } else {
            format!("{} at {}", t.glidex_id, t.directory)
        };
        let _ = writeln!(
            o,
            "{:<20}  {:>6}  {:<12}  {:<24}  {}",
            t.name,
            t.id,
            t.realm,
            projects.join(","),
            glidex
        );
    }
    o
}

/// `admission list`: the offers made to directories' tenants (D306).
pub fn offers_text(r: &pb::ListOffersResponse) -> String {
    if r.offers.is_empty() {
        return "No offers.\n".into();
    }
    let mut o = format!(
        "{:<18}  {:<9}  {:<16}  {:<16}  {:<12}  {:<16}  {}\n",
        "OFFER", "STATE", "TENANT", "NAME", "REALM", "EXPIRES", "DIRECTORY"
    );
    for x in &r.offers {
        let _ = writeln!(
            o,
            "{:<18}  {:<9}  {:<16}  {:<16}  {:<12}  {:<16}  {}",
            x.id,
            x.state,
            if x.scope == "directory" {
                "(the directory)"
            } else {
                &x.tenant
            },
            x.name,
            x.realm,
            utc(x.expires_unix),
            x.directory
        );
    }
    o
}

/// `admission directories`: each trusted directory, its realm, its feed
/// and its tenants here, and what of its feed couldn't be done (D306).
pub fn directories_text(r: &pb::ListTrustedDirectoriesResponse, now: u64) -> String {
    if r.directories.is_empty() {
        return "No trusted directories.\n".into();
    }
    let mut o = String::new();
    for d in &r.directories {
        let checked = if d.checked_unix == 0 {
            "never".to_string()
        } else {
            format!("{}s ago", now.saturating_sub(d.checked_unix))
        };
        let _ = writeln!(
            o,
            "{}  ({}, realm {})\n  feed: revision {}, answered {checked}",
            d.issuer,
            d.id,
            d.realm,
            if d.revision.is_empty() {
                "none yet"
            } else {
                d.revision.get(..12).unwrap_or(&d.revision)
            }
        );
        if d.whole {
            let _ = writeln!(
                o,
                "  trusted as a whole: tenants admitted {}, starting with caps {}",
                if d.admit == "approval" {
                    "once approved"
                } else {
                    "when they opt in"
                },
                caps_text(&d.caps)
            );
        }
        for t in &d.tenants {
            let here = if t.tenant == 0 {
                "not made yet".to_string()
            } else {
                format!("tenant {} (id {})", t.name, t.tenant)
            };
            let op = if t.operator { ", the operator" } else { "" };
            let caps = if t.caps.is_empty() {
                String::new()
            } else {
                format!(", caps {}", caps_text(&t.caps))
            };
            let _ = writeln!(o, "  {} ({}): {here}{op}{caps}", t.slug, t.id);
        }
        for t in d.pending.iter().chain(&d.refused) {
            let _ = writeln!(o, "  {} ({}): {}", t.slug, t.id, t.admission);
        }
        let stale = if d.max_staleness_minutes == 0 {
            "the cluster's default".to_string()
        } else {
            format!("{} min", d.max_staleness_minutes)
        };
        let back = if d.ui_callback.is_empty() {
            "none: offer it again with --ui"
        } else {
            &d.ui_callback
        };
        let _ = writeln!(
            o,
            "  people: logins sent back to {back}; refused once the feed is older than {stale}"
        );
        for b in &d.blocked {
            let _ = writeln!(o, "  not done yet: {b}");
        }
    }
    o
}

/// Caps as `POOL=BYTES,...`, or `none`.
pub fn caps_text(c: &[pb::PoolCap]) -> String {
    if c.is_empty() {
        return "none".into();
    }
    c.iter()
        .map(|c| format!("{}={}", c.pool, c.bytes))
        .collect::<Vec<_>>()
        .join(",")
}

/// `admission pending`: the opt-ins waiting for a security administrator,
/// and those refused, of each directory trusted as a whole (D346).
pub fn pending_text(r: &pb::ListTrustedDirectoriesResponse) -> String {
    let mut o = format!(
        "{:<10}  {:<20}  {:<24}  {}\n",
        "STATUS", "TENANT", "ID", "DIRECTORY"
    );
    let mut any = false;
    for d in &r.directories {
        for t in d.pending.iter().chain(&d.refused) {
            any = true;
            let _ = writeln!(
                o,
                "{:<10}  {:<20}  {:<24}  {}",
                t.admission, t.slug, t.id, d.issuer
            );
        }
    }
    if !any {
        return "No opt-ins pending.\n".into();
    }
    o
}

/// `project list`: each tenant's projects, the default one marked.
pub fn projects_text(r: &pb::ListTenantsResponse) -> String {
    let mut o = format!(
        "{:<20}  {:>6}  {:<20}  {:<8}  {}\n",
        "PROJECT", "ID", "TENANT", "STATE", "GLIDEX"
    );
    for t in &r.tenants {
        for p in &t.projects {
            let name = if p.is_default {
                format!("{} (default)", p.name)
            } else {
                p.name.clone()
            };
            let _ = writeln!(
                o,
                "{:<20}  {:>6}  {:<20}  {:<8}  {}",
                name,
                p.id,
                t.name,
                p.state,
                dash(&p.glidex_id)
            );
        }
    }
    o
}

/// `dataset list` (29-hsfs.md §32.2, D360), with each volume's and
/// filesystem's `used` and `referenced` in bytes (D560): `-` for a
/// bucket, or when the member that answered doesn't know them.
pub fn datasets_text(r: &pb::ListDatasetsResponse) -> String {
    let mut o = format!(
        "{:<40}  {:<10}  {:>14}  {:>14}  {:>10}  {:<12}  {:<12}  {}\n",
        "NAME", "KIND", "USED", "REFER", "FILES", "POOL", "REALM", "ID"
    );
    let bytes = |d: &pb::Dataset, b: u64| {
        if d.usage_known && d.kind != "bucket" {
            b.to_string()
        } else {
            "-".into()
        }
    };
    for d in &r.datasets {
        let _ = writeln!(
            o,
            "{:<40}  {:<10}  {:>14}  {:>14}  {:>10}  {:<12}  {:<12}  {}",
            d.name,
            d.kind,
            bytes(d, d.used),
            bytes(d, d.referenced),
            d.files.map_or("-".into(), |n| n.to_string()),
            dash(&d.pool_name),
            dash(&d.realm),
            d.id
        );
    }
    o
}

/// `dataset snapshots` (D508): a filesystem's snapshots, oldest first.
pub fn fs_snapshots_text(r: &pb::ListFilesystemSnapshotsResponse) -> String {
    let mut o = format!("{:<40}  {:>10}  {}\n", "NAME", "EPOCH", "CREATED_MS");
    for s in &r.snapshots {
        let _ = writeln!(o, "{:<40}  {:>10}  {}", s.name, s.epoch, s.created_ms);
    }
    o
}

/// `dataset get` (29-hsfs.md §32.3, D360): each property, its value and
/// where it comes from; one nothing acts on yet is marked.
pub fn dataset_properties_text(r: &pb::GetDatasetPropertiesResponse) -> String {
    let mut o = format!(
        "{:<40}  {:<12}  {:<20}  {}\n",
        "DATASET", "PROPERTY", "VALUE", "SOURCE"
    );
    for p in &r.properties {
        let source = if p.enforced {
            p.source.clone()
        } else {
            format!("{} (not enforced yet)", p.source)
        };
        let _ = writeln!(
            o,
            "{:<40}  {:<12}  {:<20}  {}",
            r.dataset, p.name, p.value, source
        );
    }
    o
}

/// `hsfs`'s usage line (29-hsfs.md §32.4, D361).
pub const HSFS_USAGE: &str = "usage: hsfs [--api ADDR] [--tls DIR] [--socket PATH] [--mgmt URL [--token-file F] [--mgmt-ca FILE] [--in-realm R]] [--timeout-secs N] [--json | -o json|yaml] list [-r] [-t volume|filesystem|bucket] [TENANT[/PROJECT[/FILESYSTEM]]] | get [-r] all|PROPERTY[,PROPERTY...] DATASET | set PROPERTY=VALUE... DATASET | inherit PROPERTY... DATASET | create [-o pool=P] [-o chunk=B] [-o stripe=N] TENANT/PROJECT/NAME | destroy [-r] DATASET | snapshot [-r] FILESYSTEM@NAME | snapshots FILESYSTEM | snapshot-destroy [-r] FILESYSTEM@NAME | rollback FILESYSTEM@NAME | clone FILESYSTEM@NAME TENANT/PROJECT/NAME | flatten FILESYSTEM | mount [-o OPTION[,OPTION...]] FILESYSTEM MOUNTPOINT";

/// Options of `hsfs` that take a value, passed to `hsctl` as they
/// are.
const HSFS_VALUED: &[&str] = &[
    "--api",
    "--tls",
    "--socket",
    "--mgmt",
    "--token-file",
    "--mgmt-ca",
    "--in-realm",
    "--timeout-secs",
    "-o",
];

/// `hsfs ARGS` as the `hsctl dataset` command it is (D361): the
/// same API, its arguments in the order `zfs` users type them. `Err` is
/// why they aren't one, for the usage line.
/// The children of filesystem `id` to mount below it (D538), from a
/// list of filesystems: each one's id and its path under the mount,
/// parents first.
pub fn child_mounts(all: &[pb::Dataset], id: &str) -> Vec<(String, String)> {
    let Some(top) = all.iter().find(|d| d.id == id) else {
        return Vec::new();
    };
    let prefix = format!("{}/", top.name);
    let mut out: Vec<(String, String)> = all
        .iter()
        .filter(|d| d.kind == "filesystem" && !d.name.contains('@'))
        .filter_map(|d| Some((d.id.clone(), d.name.strip_prefix(&prefix)?.to_string())))
        .collect();
    out.sort_by(|a, b| (a.1.matches('/').count(), &a.1).cmp(&(b.1.matches('/').count(), &b.1)));
    out
}

pub fn hsfs_args(argv: &[String]) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut words = Vec::new();
    let mut kind = None;
    // `-r`: as zfs's, with the children (D539, D540).
    let mut recursive = false;
    // `create`'s `-o NAME=VALUE`: as `zfs create -o`; `-o json` stays
    // the output's format.
    let mut made = Vec::new();
    let mut it = argv.iter();
    // `mount`'s `-o`: as mount(8)'s, any but `json` and `yaml`.
    let mut mount_opts = Vec::new();
    let mounting = argv.iter().any(|a| a == "mount");
    while let Some(a) = it.next() {
        if mounting
            && a == "-o"
            && it
                .as_slice()
                .first()
                .is_some_and(|v| !matches!(v.as_str(), "json" | "yaml"))
        {
            let v = it.next().expect("looked at");
            mount_opts.extend(v.split(',').filter(|o| !o.is_empty()).map(String::from));
        } else if a == "-o" && it.as_slice().first().is_some_and(|v| v.contains('=')) {
            let v = it.next().expect("looked at");
            made.extend(["--property".to_string(), v.clone()]);
        } else if HSFS_VALUED.contains(&a.as_str()) {
            let v = it.next().ok_or_else(|| format!("{a}: missing value"))?;
            out.extend([a.clone(), v.clone()]);
        } else if a == "--json" {
            out.push(a.clone());
        } else if a == "-r" {
            recursive = true;
        } else if a == "-t" {
            let v = it.next().ok_or("-t: missing kind")?;
            if !matches!(v.as_str(), "volume" | "filesystem" | "bucket") {
                return Err(format!("-t {v}: a kind is volume, filesystem or bucket"));
            }
            kind = Some(v.clone());
        } else if a.starts_with('-') && a.len() > 1 {
            return Err(format!("unknown option {a}"));
        } else {
            words.push(a.as_str());
        }
    }
    let Some((&verb, rest)) = words.split_first() else {
        return Err("no command given".into());
    };
    if kind.is_some() && verb != "list" {
        return Err("-t is for list".into());
    }
    // A list of a filesystem has its children already.
    if recursive
        && !matches!(
            verb,
            "snapshot" | "destroy" | "list" | "get" | "snapshot-destroy"
        )
    {
        return Err("-r is for snapshot, snapshot-destroy, destroy, get and list".into());
    }
    if !made.is_empty() && verb != "create" {
        return Err("-o NAME=VALUE is for create".into());
    }
    if !mount_opts.is_empty() && verb != "mount" {
        return Err("mount options are for mount".into());
    }
    out.extend(["dataset".to_string(), verb.to_string()]);
    let props = |p: &[&str], out: &mut Vec<String>| {
        for x in p {
            out.extend(["--property".to_string(), x.to_string()]);
        }
    };
    match (verb, rest) {
        ("list", []) => {}
        ("list", [under]) => out.extend(["--under".to_string(), under.to_string()]),
        ("get", [which, dataset]) => {
            out.extend(["--dataset".to_string(), dataset.to_string()]);
            if *which != "all" {
                props(&which.split(',').collect::<Vec<_>>(), &mut out);
            }
        }
        ("set", [ps @ .., dataset]) if !ps.is_empty() && ps.iter().all(|p| p.contains('=')) => {
            out.extend(["--dataset".to_string(), dataset.to_string()]);
            props(ps, &mut out);
        }
        ("inherit", [ps @ .., dataset])
            if !ps.is_empty() && ps.iter().all(|p| !p.contains('=')) =>
        {
            out.extend(["--dataset".to_string(), dataset.to_string()]);
            props(ps, &mut out);
        }
        // Without -V or -b, a filesystem (§32.4): the only kind made
        // here yet (D474).
        ("create", [dataset]) => {
            out.extend(["--dataset".to_string(), dataset.to_string()]);
            out.extend(made);
        }
        ("destroy", [dataset]) => out.extend(["--dataset".to_string(), dataset.to_string()]),
        // As `zfs snapshot fs@name` (D508); the filesystem's own `@<id>`
        // qualifier, if any, comes before the snapshot's.
        ("snapshot", [named]) => {
            let Some((fs, snap)) = named
                .rsplit_once('@')
                .filter(|(f, s)| !f.is_empty() && !s.is_empty())
            else {
                return Err(format!("{named}: a snapshot is named FILESYSTEM@NAME"));
            };
            out.extend(["--dataset".to_string(), fs.to_string()]);
            out.extend(["--name".to_string(), snap.to_string()]);
        }
        ("snapshots", [fs]) => out.extend(["--dataset".to_string(), fs.to_string()]),
        // Not `destroy FS@NAME`: `FS@ID` names a filesystem (D519). As
        // `zfs rollback fs@name` (D511).
        ("snapshot-destroy" | "rollback", [named]) => {
            let Some((fs, snap)) = named
                .rsplit_once('@')
                .filter(|(f, s)| !f.is_empty() && !s.is_empty())
            else {
                return Err(format!("{named}: a snapshot is named FILESYSTEM@NAME"));
            };
            out.extend(["--dataset".to_string(), fs.to_string()]);
            out.extend(["--name".to_string(), snap.to_string()]);
        }
        // As `zfs clone fs@snap newfs` (D509).
        ("clone", [named, to]) => {
            let Some((fs, snap)) = named
                .rsplit_once('@')
                .filter(|(f, s)| !f.is_empty() && !s.is_empty())
            else {
                return Err(format!("{named}: a snapshot is named FILESYSTEM@NAME"));
            };
            out.extend(["--dataset".to_string(), fs.to_string()]);
            out.extend(["--name".to_string(), snap.to_string()]);
            out.extend(["--target".to_string(), to.to_string()]);
            // As `zfs clone`, it answers once the clone is made: the
            // operation followed until done (a day at most).
            out.extend(["--wait".to_string(), "86400".to_string()]);
        }
        // A clone made to stand alone (D532): `zfs promote`'s place, but a
        // copy. It answers once done, as `zfs promote` does.
        ("flatten", [fs]) => {
            out.extend(["--dataset".to_string(), fs.to_string()]);
            out.extend(["--wait".to_string(), "86400".to_string()]);
        }
        ("mount", [fs, dir]) => {
            out.extend(["--dataset".to_string(), fs.to_string()]);
            out.extend(["--mountpoint".to_string(), dir.to_string()]);
            for o in mount_opts {
                out.extend(["--mount-option".to_string(), o]);
            }
        }
        (
            "list" | "get" | "set" | "inherit" | "create" | "destroy" | "mount" | "snapshot"
            | "snapshots" | "snapshot-destroy" | "rollback" | "clone" | "flatten",
            _,
        ) => {
            return Err(format!("wrong arguments for `hsfs {verb}`"));
        }
        _ => return Err(format!("no such command: {verb}")),
    }
    if let Some(k) = kind {
        out.extend(["--kind".to_string(), k]);
    }
    if recursive && verb != "list" {
        out.push("--recursive".to_string());
    }
    Ok(out)
}

pub fn realms_text(r: &pb::ListRealmsResponse) -> String {
    let mut o = format!(
        "{:<12}  {:>4}  {:<24}  {:<24}  {:<24}  {}\n",
        "REALM", "ID", "TENANTS", "POOLS", "HOSTS", "DESCRIPTION"
    );
    let list = |v: Vec<String>, none: &str| {
        if v.is_empty() {
            none.to_string()
        } else {
            v.join(",")
        }
    };
    for x in &r.realms {
        let tenants = if x.id == 0 {
            "the others".to_string()
        } else {
            list(x.tenants.iter().map(u32::to_string).collect(), "-")
        };
        let _ = writeln!(
            o,
            "{:<12}  {:>4}  {:<24}  {:<24}  {:<24}  {}",
            x.name,
            x.id,
            tenants,
            list(x.pools.clone(), "-"),
            list(x.hosts.clone(), "-"),
            x.description
        );
    }
    let _ = writeln!(
        o,
        "Every realm may use: {}",
        list(r.open_pools.clone(), "no pool")
    );
    // Management clients bound to realms (D311).
    for c in &r.clients {
        // Unbound, a client is listed for its token roles alone (D382).
        if !c.realms.is_empty() {
            let _ = writeln!(o, "Client {} acts in: {}", c.client, c.realms.join(","));
        }
        if !c.token_roles.is_empty() {
            let _ = writeln!(
                o,
                "Client {} may make join tokens for: {}",
                c.client,
                c.token_roles.join(",")
            );
        }
    }
    o
}

/// Buckets as administrators see them, `tenant/bucket` (D246).
pub fn s3_buckets_text(buckets: &[pb::S3Bucket]) -> String {
    if buckets.is_empty() {
        return "no S3 buckets\n".into();
    }
    let mut o = format!(
        "{:<40}  {:<12}  {:<16}  {:<16}  {:>10}  {:>14}  {}\n",
        "BUCKET", "REALM", "DATA POOL", "INDEX POOL", "OBJECTS", "BYTES", "CREATED (UTC)"
    );
    let pool = |name: &str, id: u32| {
        if name.is_empty() {
            format!("#{id} (deleted)")
        } else {
            name.to_string()
        }
    };
    for b in buckets {
        // Not known: made before buckets were counted, or the count failed.
        let (objects, bytes) = if b.counted {
            (b.objects.to_string(), b.bytes.to_string())
        } else {
            ("-".into(), "-".into())
        };
        let _ = writeln!(
            o,
            "{:<40}  {:<12}  {:<16}  {:<16}  {:>10}  {:>14}  {}",
            format!("{}/{}", b.tenant, b.name),
            b.realm,
            pool(&b.data_pool, b.data_pool_id),
            pool(&b.index_pool, b.index_pool_id),
            objects,
            bytes,
            utc(b.created_unix)
        );
    }
    o
}

/// Where new buckets go (D232).
pub fn s3_placements_text(r: &pb::ListS3PlacementsResponse) -> String {
    if r.placements.is_empty() {
        return "no S3 placements: buckets can't be created until `s3 placement set --name default` names pools\n".into();
    }
    let mut o = format!(
        "{:<12}  {:<20}  {:<20}  {}\n",
        "REALM", "PLACEMENT", "DATA POOL", "INDEX POOL"
    );
    // A pool deleted since shows by its id.
    let pool = |name: &str, id: u32| {
        if name.is_empty() {
            format!("#{id} (deleted)")
        } else {
            format!("{name} (#{id})")
        }
    };
    for p in &r.placements {
        let _ = writeln!(
            o,
            "{:<12}  {:<20}  {:<20}  {}",
            p.realm,
            p.name,
            pool(&p.data_pool, p.data_pool_id),
            pool(&p.index_pool, p.index_pool_id)
        );
    }
    o
}

pub fn tokens_text(r: &pb::ListTokensResponse) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{:<12}  {:<5} {:<16}  {:<8} CREATED BY",
        "TOKEN", "ROLE", "EXPIRES (UTC)", "STATE"
    );
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    for t in &r.tokens {
        let state = if t.revoked {
            "revoked"
        } else if t.used {
            "used"
        } else if t.expires_unix <= now {
            "expired"
        } else {
            "valid"
        };
        // A host a bound management client joins is bound to its
        // realms (D383).
        let binds = if t.bind_realms.is_empty() {
            String::new()
        } else {
            format!(" (binds host {} to {})", t.name, t.bind_realms.join(","))
        };
        let _ = writeln!(
            o,
            "{:<12}  {:<5} {:<16}  {:<8} {}{binds}",
            t.id,
            t.role,
            utc(t.expires_unix),
            state,
            t.created_by
        );
    }
    o
}

fn state_str(op: &pb::Operation) -> &'static str {
    use pb::OperationState as S;
    match op.state.as_known() {
        Some(S::OPERATION_STATE_RUNNING) => "running",
        Some(S::OPERATION_STATE_DONE) => "done",
        Some(S::OPERATION_STATE_FAILED) => "failed",
        Some(S::OPERATION_STATE_CANCELLED) => "cancelled",
        _ => "unknown",
    }
}

/// One line about an operation, for `op watch`.
pub fn op_line(op: &pb::Operation) -> String {
    format!(
        "{} {} {}: {} ({}/{}): {}",
        op.id,
        op.kind,
        op.target,
        state_str(op),
        op.done,
        op.total,
        op.message
    )
}

/// `hsctl op list` and `op get`.
pub fn ops_text(ops: &[pb::Operation]) -> String {
    let mut o = String::new();
    let _ = writeln!(
        o,
        "{:<16}  {:<11} {:<10} {:<9} {:>9}  {:<16}  {:<12}  MESSAGE",
        "OPERATION", "KIND", "TARGET", "STATE", "PROGRESS", "STARTED (UTC)", "REALM"
    );
    for op in ops {
        let _ = writeln!(
            o,
            "{:<16}  {:<11} {:<10} {:<9} {:>9}  {:<16}  {:<12}  {}",
            op.id,
            op.kind,
            op.target,
            state_str(op),
            format!("{}/{}", op.done, op.total),
            utc(op.started_unix),
            // Empty for the cluster's own (D283).
            dash(&op.realm),
            op.message
        );
    }
    o
}

/// What `pg promote` did (D359), or with `dry` would do: each PG, what
/// each live member of its up set holds, and the member promoted or why
/// none is.
pub fn promotions_text(pool: u32, dry: bool, r: &pb::PromotePgsResponse) -> String {
    let mut o = String::new();
    if r.pgs.is_empty() {
        let _ = writeln!(o, "pool {pool} has no PG whose copies are lost");
        return o;
    }
    let _ = writeln!(
        o,
        "{:<10} {:<36} {:>7}  PROMOTED",
        "PG", "MEMBERS (OBJECTS)", "DIFFER"
    );
    let mut n = 0;
    for p in &r.pgs {
        let members: Vec<String> = p
            .candidates
            .iter()
            .map(|c| match c.objects {
                Some(k) => format!("{} ({k})", c.device),
                None => format!("{} (?)", c.device),
            })
            .collect();
        let members = if members.is_empty() {
            "none live".to_string()
        } else {
            members.join(", ")
        };
        let what = match p.device {
            Some(d) => {
                n += 1;
                format!("device {d}")
            }
            None => format!("no: {}", p.refused),
        };
        let _ = writeln!(
            o,
            "{:<10} {:<36} {:>7}  {what}",
            format!("{pool}.{}", p.pg),
            members,
            p.differ
        );
    }
    if dry {
        let _ = writeln!(
            o,
            "dry run: {n} of {} PG(s) would be promoted; nothing changed",
            r.pgs.len()
        );
    } else {
        let _ = writeln!(
            o,
            "{n} of {} PG(s) promoted (map epoch {}); what only their lost copies held is given up",
            r.pgs.len(),
            r.map_epoch
        );
    }
    o
}

/// The PGs a drain moves, as `drain` and `drain --dry-run` print them.
pub fn moves_text(moves: &[pb::PgMove]) -> String {
    let set = |v: &[u32]| {
        let parts: Vec<String> = v
            .iter()
            .map(|d| {
                if *d == u32::MAX {
                    "-".to_string()
                } else {
                    d.to_string()
                }
            })
            .collect();
        format!("[{}]", parts.join(","))
    };
    let mut o = String::new();
    if moves.is_empty() {
        return o;
    }
    let _ = writeln!(o, "{:<10} {:<24} AFTER", "PG", "BEFORE");
    for m in moves {
        let _ = writeln!(
            o,
            "{:<10} {:<24} {}",
            format!("{}.{}", m.pool, m.pg),
            set(&m.before),
            set(&m.after)
        );
    }
    o
}

/// `v` as YAML (`-o yaml`). Strings are written as JSON strings, which
/// YAML reads as they are, so no value is misread as a number or a bool.
pub fn to_yaml(v: &serde_json::Value) -> String {
    fn scalar(v: &serde_json::Value) -> Option<String> {
        use serde_json::Value as V;
        match v {
            V::Null => Some("null".into()),
            V::Bool(b) => Some(b.to_string()),
            V::Number(n) => Some(n.to_string()),
            V::String(s) => Some(serde_json::to_string(s).expect("json")),
            V::Array(a) if a.is_empty() => Some("[]".into()),
            V::Object(m) if m.is_empty() => Some("{}".into()),
            _ => None,
        }
    }
    fn go(v: &serde_json::Value, indent: usize, out: &mut String) {
        let pad = " ".repeat(indent);
        match v {
            serde_json::Value::Object(m) => {
                // Keys in order, whatever serde_json's map keeps (a
                // dependency may turn on `preserve_order`).
                let mut keys: Vec<_> = m.iter().collect();
                keys.sort_by(|a, b| a.0.cmp(b.0));
                for (k, x) in keys {
                    match scalar(x) {
                        Some(s) => out.push_str(&format!("{pad}{k}: {s}\n")),
                        None => {
                            out.push_str(&format!("{pad}{k}:\n"));
                            go(x, indent + 2, out);
                        }
                    }
                }
            }
            serde_json::Value::Array(a) => {
                for x in a {
                    match scalar(x) {
                        Some(s) => out.push_str(&format!("{pad}- {s}\n")),
                        None => {
                            // The item's first line after the dash.
                            let mut inner = String::new();
                            go(x, indent + 2, &mut inner);
                            let inner = inner.trim_start_matches(' ');
                            out.push_str(&format!("{pad}- {inner}"));
                        }
                    }
                }
            }
            x => out.push_str(&format!("{pad}{}\n", scalar(x).unwrap_or_default())),
        }
    }
    let mut out = String::new();
    go(v, 0, &mut out);
    out
}

/// A person's login at a glidex directory for the command line (D307):
/// what `auth login --directory` keeps in `--token-file`, which `--mgmt`
/// renews when its access token is about to expire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirToken {
    /// The directory's issuer, where its device and token endpoints are.
    pub directory: String,
    /// Its certificate's SHA-256, when pinned rather than checked against
    /// the host's CAs.
    pub pin: Option<String>,
    /// The cluster the access token is for.
    pub cluster_id: String,
    pub access_token: String,
    pub refresh_token: String,
    /// When the access token expires (seconds since the epoch).
    pub expires_at: u64,
}

impl DirToken {
    pub fn to_json(&self) -> String {
        serde_json::json!({
            "directory": self.directory, "pin": self.pin, "cluster_id": self.cluster_id,
            "access_token": self.access_token, "refresh_token": self.refresh_token,
            "expires_at": self.expires_at,
        })
        .to_string()
    }

    pub fn parse(s: &str) -> Option<DirToken> {
        let v: serde_json::Value = serde_json::from_str(s).ok()?;
        Some(DirToken {
            directory: v["directory"].as_str()?.to_string(),
            pin: v["pin"].as_str().map(String::from),
            cluster_id: v["cluster_id"].as_str()?.to_string(),
            access_token: v["access_token"].as_str()?.to_string(),
            refresh_token: v["refresh_token"].as_str().unwrap_or_default().to_string(),
            expires_at: v["expires_at"].as_u64().unwrap_or(0),
        })
    }
}

/// What a token file or `$HYPERSTOR_TOKEN` holds (§23.9.1, D307).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Credential {
    /// mgmt's own API token, `hst_…`.
    Mgmt(String),
    /// A glidex API token, `gxt_…`, that lists this cluster.
    Glidex(String),
    /// A directory's access token for this cluster (a JWT), as `gxctl
    /// auth token --cluster ID` prints it.
    Access(String),
    /// A login kept by `auth login --directory`.
    Directory(DirToken),
}

/// `s` as a credential, or `None` if it is none.
pub fn credential(s: &str) -> Option<Credential> {
    let s = s.trim();
    if s.starts_with('{') {
        return DirToken::parse(s).map(Credential::Directory);
    }
    let token_chars = |t: &str| {
        !t.is_empty()
            && t.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    };
    if !token_chars(s) {
        return None;
    }
    if s.starts_with("hst_") {
        Some(Credential::Mgmt(s.into()))
    } else if s.starts_with("gxt_") {
        Some(Credential::Glidex(s.into()))
    } else if s.split('.').count() == 3 && s.split('.').all(|p| !p.is_empty()) {
        Some(Credential::Access(s.into()))
    } else {
        None
    }
}

/// An HTTP/1.1 response: its status, and its body as JSON (`null` when it
/// isn't), the body read whole or in chunks.
pub fn parse_http(raw: &[u8]) -> Result<(u16, serde_json::Value), String> {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("no HTTP response")?;
    let head = String::from_utf8_lossy(&raw[..split]).to_string();
    let mut body = raw[split + 4..].to_vec();
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .ok_or("no HTTP status")?;
    let chunked = head.lines().any(|l| {
        l.split_once(':').is_some_and(|(k, v)| {
            k.trim().eq_ignore_ascii_case("transfer-encoding")
                && v.trim().eq_ignore_ascii_case("chunked")
        })
    });
    if chunked {
        let mut out = Vec::new();
        let mut rest = &body[..];
        while let Some(eol) = rest.windows(2).position(|w| w == b"\r\n") {
            let size = std::str::from_utf8(&rest[..eol])
                .ok()
                .and_then(|l| usize::from_str_radix(l.split(';').next()?.trim(), 16).ok())
                .ok_or("a broken chunk")?;
            rest = &rest[eol + 2..];
            if size == 0 || rest.len() < size {
                break;
            }
            out.extend_from_slice(&rest[..size]);
            rest = rest.get(size + 2..).unwrap_or_default();
        }
        body = out;
    }
    Ok((
        status,
        serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null),
    ))
}

/// The data networks the volume commands reach devices on (D340):
/// `--networks NAME,...|none` if given, else the `networks` line
/// `hyperstor-install` writes into `hsctl.conf` (the host's
/// client networks, D289), else none: devices' addresses.
pub fn data_networks(flag: Option<&str>, conf: Option<&str>) -> Result<Vec<String>, String> {
    let (given, from) = match (flag, conf) {
        (Some(f), _) => (f, "--networks"),
        (None, Some(c)) => (c, "the networks line of hsctl.conf"),
        (None, None) => return Ok(Vec::new()),
    };
    if given == "none" {
        return Ok(Vec::new());
    }
    let names: Vec<String> = given.split(',').map(|n| n.trim().to_string()).collect();
    if names
        .iter()
        .any(|n| n.is_empty() || n == "none" || n.contains(char::is_whitespace))
    {
        return Err(format!("{from}: NAME[,NAME...] or none, not {given:?}"));
    }
    Ok(names)
}

/// The names in `networks` that aren't among the cluster's `known`.
pub fn unknown_networks<'a>(
    networks: &[String],
    known: impl Iterator<Item = &'a String> + Clone,
) -> Vec<String> {
    networks
        .iter()
        .filter(|n| !known.clone().any(|k| k == *n))
        .cloned()
        .collect()
}

/// Where the volume commands reach devices, for `io-test`'s report.
pub fn networks_said(networks: &[String]) -> String {
    match networks {
        [] => "at the devices' addresses".to_string(),
        [one] => format!("on network {one}"),
        many => format!("on networks {}", many.join(", ")),
    }
}

#[cfg(test)]
mod tests {
    /// D589: what the passes still have to read, and how long it takes.
    #[test]
    fn pools_show_dedup_catching_up() {
        let text = |bytes: Option<u64>| {
            pools_text(&pb::GetStatusResponse {
                pools: vec![pb::Pool {
                    id: 1,
                    dedup_cold_after: Some(60),
                    dedup_backlog_bytes: bytes,
                    dedup_backlog_rate: Some(64 << 20),
                    dedup_backlog_secs: Some(11_100),
                    dedup_backlog_since: Some(0),
                    ..Default::default()
                }],
                ..Default::default()
            })
        };
        assert!(!text(None).contains("catch"), "not known");
        let t = text(Some(0));
        assert!(
            t.contains("pool 1: dedup caught up: no cold data left to read this round\n"),
            "{t}"
        );
        let t = text(Some(3 << 30));
        assert!(
            t.contains("pool 1: dedup catching up: 3.0 GiB to read, about 3 h 5 min left at 64.0 MiB/s, since 1970-01-01"),
            "{t}"
        );
        let left: Vec<String> = [45, 60, 61, 3600, 187_200].map(left_text).into();
        assert_eq!(left, ["45 s", "1 min", "2 min", "1 h 0 min", "2 d 4 h"]);
    }

    /// Dedup's savings (D555): with dedup on, on its line; with it off,
    /// only while content objects are left; nothing before a sweep
    /// measured.
    #[test]
    fn pools_show_what_dedup_saved() {
        use super::{bytes_text, pb, pools_text};
        assert_eq!(bytes_text(0), "0 B");
        assert_eq!(bytes_text(1023), "1023 B");
        assert_eq!(bytes_text(1536 << 10), "1.5 MiB");
        assert_eq!(bytes_text(3 << 40), "3.0 TiB");
        let pool = |on: bool, measured: Option<(u64, u64)>| pb::GetStatusResponse {
            pools: vec![pb::Pool {
                id: 1,
                name: "rbd".into(),
                kind: "replicated".into(),
                autoscale: true,
                dedup_cold_after: on.then_some(60),
                dedup_referenced_bytes: measured.map(|m| m.0),
                dedup_content_bytes: measured.map(|m| m.1),
                dedup_sweep: measured.map(|_| 7),
                ..Default::default()
            }],
            ..Default::default()
        };
        let t = pools_text(&pool(true, None));
        assert!(t.contains("pool 1: dedup on, cold after 60 s\n"), "{t}");
        let t = pools_text(&pool(true, Some((3 << 20, 1 << 20))));
        assert!(
            t.contains(
                "pool 1: dedup on, cold after 60 s, saved 2.0 MiB (3.0 MiB referenced in 1.0 MiB of content objects) at sweep 7\n"
            ),
            "{t}"
        );
        let t = pools_text(&pool(false, Some((0, 1 << 20))));
        assert!(
            t.contains("pool 1: dedup off, saved 0 B (0 B referenced in 1.0 MiB of content objects) at sweep 7\n"),
            "{t}"
        );
        let t = pools_text(&pool(false, Some((0, 0))));
        assert!(!t.contains("dedup"), "{t}");
    }

    #[test]
    fn the_volume_commands_networks_come_from_the_flag_then_the_conf() {
        use super::{data_networks, networks_said, unknown_networks};
        let v = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(data_networks(None, None), Ok(vec![]));
        assert_eq!(data_networks(None, Some("fast")), Ok(v(&["fast"])));
        assert_eq!(
            data_networks(Some("ib,fast"), Some("fast")),
            Ok(v(&["ib", "fast"]))
        );
        assert_eq!(data_networks(Some("none"), Some("fast")), Ok(vec![]));
        assert_eq!(data_networks(None, Some("none")), Ok(vec![]));
        let e = data_networks(Some("fast,,ib"), None).unwrap_err();
        assert!(e.starts_with("--networks:"), "{e}");
        let e = data_networks(None, Some("a b")).unwrap_err();
        assert!(e.contains("hsctl.conf"), "{e}");
        assert!(data_networks(Some(""), None).is_err());
        let known = v(&["fast", "slow"]);
        assert_eq!(
            unknown_networks(&v(&["fast", "ib"]), known.iter()),
            v(&["ib"])
        );
        assert_eq!(networks_said(&[]), "at the devices' addresses");
        assert_eq!(networks_said(&v(&["fast"])), "on network fast");
        assert_eq!(networks_said(&v(&["ib", "fast"])), "on networks ib, fast");
    }

    #[test]
    fn buckets_are_named_tenant_slash_bucket() {
        use super::{pb, s3_buckets_text};
        assert_eq!(s3_buckets_text(&[]), "no S3 buckets\n");
        let b = pb::S3Bucket {
            tenant: 7,
            name: "photos".into(),
            created_unix: 0,
            data_pool: String::new(),
            data_pool_id: 3,
            index_pool: "flash".into(),
            index_pool_id: 1,
            realm: "acme".into(),
            ..Default::default()
        };
        let counted = pb::S3Bucket {
            name: "logs".into(),
            counted: true,
            objects: 12,
            bytes: 3456,
            ..b.clone()
        };
        let t = s3_buckets_text(&[b, counted]);
        let row = t.lines().nth(1).unwrap();
        assert!(row.starts_with("7/photos "), "{t}");
        assert!(
            row.contains("acme") && row.contains("#3 (deleted)") && row.contains("flash"),
            "{t}"
        );
        // Not counted: dashes, not zeros.
        assert!(row.contains(" - ") && !row.contains(" 0 "), "{t}");
        let row = t.lines().nth(2).unwrap();
        assert!(row.contains(" 12 ") && row.contains(" 3456 "), "{t}");
    }

    #[test]
    fn leader_only_calls_find_the_leaders_api() {
        let m = |id, leader, api: &str| pb::Member {
            id,
            leader,
            voter: true,
            api_address: api.into(),
            ..Default::default()
        };
        let three = [
            m(1, false, "10.0.0.1:8850"),
            m(2, true, "10.0.0.2:8850"),
            m(3, false, ""),
        ];
        assert_eq!(leader_api(&three, true, false).unwrap(), "10.0.0.2:8850");
        assert_eq!(leader_api(&three, false, true).unwrap(), "10.0.0.2:8850");
        let e = leader_api(&three, false, false).unwrap_err();
        assert!(e.contains("10.0.0.2:8850") && e.contains("--tls"), "{e}");
        let older = [m(1, false, ""), m(2, true, "")];
        let e = leader_api(&older, true, false).unwrap_err();
        assert!(e.contains("member 2 leads"), "{e}");
        let none = [m(1, false, "10.0.0.1:8850")];
        assert!(
            leader_api(&none, true, false)
                .unwrap_err()
                .contains("no member leads")
        );
        let text = members_text(&three);
        assert!(text.lines().next().unwrap().ends_with("API"), "{text}");
        assert!(text.contains("10.0.0.2:8850") && text.lines().nth(3).unwrap().ends_with(" -"));
    }

    #[test]
    fn a_members_state_is_the_leaders_view() {
        let m = |id, leader, behind: Option<u64>, heard_ms: Option<u64>| pb::Member {
            id,
            leader,
            voter: true,
            matched: behind.map(|b| 5000 - b),
            behind,
            heard_ms,
            ..Default::default()
        };
        let four = [
            m(1, true, Some(0), None),
            m(2, false, Some(3), Some(40)),
            m(3, false, Some(4000), Some(40)),
            m(4, false, Some(0), Some(5000)),
            m(5, false, None, Some(40)),
        ];
        let states: Vec<_> = four.iter().map(|x| member_state(x, &four)).collect();
        assert_eq!(
            states,
            ["in step", "in step", "behind", "no reply", "behind"]
        );
        // A follower's list has no progress: no state.
        let theirs = [m(1, true, None, None), m(2, false, None, Some(40))];
        assert_eq!(member_state(&theirs[1], &theirs), "-");
        let text = members_text(&four);
        let row = text.lines().nth(3).unwrap();
        assert!(row.contains(" 4000 ") && row.contains(" behind "), "{text}");
    }

    #[test]
    fn heat_shows_a_digit_per_pg_and_the_busiest_volumes() {
        let r = pb::GetPgHeatResponse {
            read_ops: vec![0.0, 10.0, 80.0, 40.0],
            write_ops: vec![0.0; 4],
            top: vec![pb::VolumeHeat {
                id: "ab".into(),
                name: "db".into(),
                pool: 1,
                ops: 70.0,
                bytes: 2.0 * 1048576.0,
                ..Default::default()
            }],
            ..Default::default()
        };
        let t = pg_heat_text(1, false, &r);
        assert!(t.contains("     0  .295\n"), "{t}");
        assert!(t.contains("the busiest 80/s, all 130/s"), "{t}");
        assert!(t.contains("db") && t.contains("2.0"), "{t}");
        assert!(pg_heat_text(1, true, &r).contains("     0  ....\n"));
    }

    #[test]
    fn quantiles_merge_buckets() {
        let mut b = vec![0u32; 14];
        b[2] = 98;
        b[9] = 2;
        assert_eq!(quantile_us(&b, 5000, 0.5), 64);
        assert_eq!(quantile_us(&b, 5000, 0.99), 5000, "capped at the max");
        assert_eq!(quantile_us(&[0; 14], 0, 0.99), 0);
    }

    #[test]
    fn perf_and_findings_read_as_tables() {
        let svc = |b: usize| {
            let mut buckets = vec![0u32; 14];
            buckets[b] = 10;
            buckets
        };
        let d = pb::DevicePerf {
            device: 1002,
            node: 1,
            kind: "nvme".into(),
            samples: vec![pb::PerfSample {
                unix_ms: 5000,
                window_ms: 5000,
                read_ops: 120.0,
                write_ops: 30.0,
                read_bytes: 1048576.0,
                write_bytes: 0.0,
                reads: buffa::MessageField::some(pb::ServiceTime {
                    count: 10,
                    p50_us: 64,
                    p99_us: 64,
                    max_us: 60,
                    buckets: svc(2),
                    ..Default::default()
                }),
                commits: buffa::MessageField::some(pb::ServiceTime {
                    count: 10,
                    p50_us: 2048,
                    p99_us: 2048,
                    max_us: 1900,
                    buckets: svc(7),
                    ..Default::default()
                }),
                inflight_max: 7,
                ..Default::default()
            }],
            drive: buffa::MessageField::some(pb::Drive {
                model: "M".into(),
                temperature_c: Some(41.0),
                link_width: Some(2),
                link_width_max: Some(4),
                link_speed: Some(8.0),
                link_speed_max: Some(16.0),
                numa_node: 1,
                smart: buffa::MessageField::some(pb::Smart {
                    percentage_used: 3,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let r = pb::ListDevicePerfResponse {
            devices: vec![d.clone()],
            ..Default::default()
        };
        let t = perf_text(&r);
        assert!(
            t.contains("1002") && t.contains("nvme") && t.contains("120"),
            "{t}"
        );
        assert!(
            t.contains("60us") && t.contains("1.9ms") && t.contains("41C") && t.contains("3%"),
            "{t}"
        );
        let t = device_perf_text(&d);
        assert!(
            t.contains("link      x2 at 8.0 GT/s (can do x4 at 16.0 GT/s)"),
            "{t}"
        );
        assert!(t.contains("3% used"), "{t}");
        let f = pb::ListFindingsResponse {
            findings: vec![pb::Finding {
                rule: "pcie-link".into(),
                severity: "warn".into(),
                subject: "device 1002".into(),
                title: "T".into(),
                evidence: "E".into(),
                action: "A".into(),
                command: "hsctl perf --device 1002".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let t = findings_text(&f);
        assert!(
            t.starts_with("[warn] T  (device 1002, rule pcie-link)\n"),
            "{t}"
        );
        assert!(t.contains("    $ hsctl perf --device 1002"), "{t}");
        assert!(
            findings_text(&pb::ListFindingsResponse::default()).starts_with("nothing to suggest")
        );
    }

    use super::*;

    /// §33.4: `data-tls status` names who `require` would cut off, in
    /// `allow` only, and says when it can't know.
    #[test]
    fn data_tls_status_names_who_would_be_cut_off() {
        let peer = |addr: &str, connections: u32, nodes: &[u32]| pb::UnauthenticatedPeer {
            addr: addr.into(),
            connections,
            nodes: nodes.to_vec(),
            ..Default::default()
        };
        let status = |mode: &str, known: bool, peers: Vec<pb::UnauthenticatedPeer>| {
            data_tls_status_text(&pb::GetDataTlsResponse {
                data_tls: mode.into(),
                unauthenticated: peers,
                unauthenticated_known: known,
                ..Default::default()
            })
        };
        let t = status(
            "allow",
            true,
            vec![peer("192.0.2.7", 12, &[0, 2]), peer("2001:db8::7", 1, &[1])],
        );
        assert!(t.starts_with("data path TLS: allow: "), "{t}");
        assert!(t.contains("`require` would cut them off"), "{t}");
        let rows: Vec<Vec<&str>> = t
            .lines()
            .skip(3)
            .map(|l| l.split_whitespace().collect())
            .collect();
        assert_eq!(
            rows,
            [
                vec!["192.0.2.7", "12", "0,2"],
                vec!["2001:db8::7", "1", "1"]
            ],
            "{t}"
        );
        // Nobody; a member that isn't the leader; and no list in the
        // other modes, whatever came.
        assert!(status("allow", true, vec![]).contains("no address connected without"));
        let t = status("allow", false, vec![]);
        assert!(t.contains("only the map service's leader knows"), "{t}");
        for mode in ["off", "require"] {
            let t = status(mode, true, vec![peer("192.0.2.7", 1, &[0])]);
            assert_eq!(t.lines().count(), 1, "{t}");
        }
    }

    fn status(degraded: bool) -> pb::GetStatusResponse {
        let mut m = hyperstor_meta::parse_cluster(
            "cluster 9\nnode 0 rack 0 127.0.0.1:9100\nnode 1 rack 0 127.0.0.1:9101\n\
             node 2 rack 0 127.0.0.1:9102\npool 1 vol replicated size 3 min 2 pgs 8 domain host\n",
        )
        .unwrap();
        if degraded {
            m.nodes.get_mut(&2).unwrap().up = false;
            m.recompute();
        }
        hyperstor_meta::api::status(
            &m,
            None,
            &Default::default(),
            &Default::default(),
            "127.0.0.1:8849",
        )
    }

    #[test]
    fn status_text_shows_health_reasons_and_pools() {
        let ok = status(false);
        assert!(is_ok(&ok));
        let t = status_text(&ok);
        assert!(t.contains("health  ok"), "{t}");
        assert!(t.contains("nodes   3 up of 3; devices 3 in of 3"), "{t}");
        assert!(t.contains("space   - (devices report"), "{t}");
        let bad = status(true);
        assert!(!is_ok(&bad));
        let t = status_text(&bad);
        assert!(t.contains("health  warn"), "{t}");
        assert!(t.contains("warn  1 node(s) down: 2"), "{t}");
    }

    #[test]
    fn status_text_sums_the_space_of_devices_in() {
        let mut s = status(false);
        let gib = 1u64 << 30;
        for (i, d) in s.nodes.iter_mut().flat_map(|n| &mut n.devices).enumerate() {
            match i {
                0 => {
                    d.total_bytes = Some(100 * gib);
                    d.free_bytes = Some(75 * gib);
                }
                // Out: its space doesn't count.
                1 => {
                    d.up_in = false;
                    d.total_bytes = Some(100 * gib);
                    d.free_bytes = Some(100 * gib);
                }
                _ => {}
            }
        }
        let t = status_text(&s);
        assert!(
            t.contains("space   75.0G free of 100.0G raw (25% used); 1 device(s) not reported"),
            "{t}"
        );
    }

    /// D55: every RPC in the protos has a command (or is called by the
    /// installer), and the table names no RPC the protos lack.
    #[test]
    fn hsfs_is_hsctl_dataset_in_zfs_order() {
        let v = |s: &str| -> Vec<String> { s.split(' ').map(String::from).collect() };
        let ok = |s: &str| hsfs_args(&v(s)).unwrap().join(" ");
        assert_eq!(ok("list"), "dataset list");
        assert_eq!(
            ok("--api a:1 list -t bucket acme"),
            "--api a:1 dataset list --under acme --kind bucket"
        );
        assert_eq!(
            ok("get quota,pool acme/ml/root --json"),
            "--json dataset get --dataset acme/ml/root --property quota --property pool"
        );
        assert_eq!(ok("get all acme"), "dataset get --dataset acme");
        assert_eq!(
            ok("set quota=1T readonly=on acme/ml"),
            "dataset set --dataset acme/ml --property quota=1T --property readonly=on"
        );
        assert_eq!(
            ok("-o yaml inherit quota acme/ml"),
            "-o yaml dataset inherit --dataset acme/ml --property quota"
        );
        assert_eq!(
            ok("create -o pool=fast -o json -o stripe=4 acme/ml/home"),
            "-o json dataset create --dataset acme/ml/home --property pool=fast --property stripe=4"
        );
        assert_eq!(
            ok("destroy acme/ml/home"),
            "dataset destroy --dataset acme/ml/home"
        );
        assert_eq!(
            ok("snapshot acme/ml/home@monday"),
            "dataset snapshot --dataset acme/ml/home --name monday"
        );
        assert_eq!(
            ok("-o json snapshots acme/ml/home"),
            "-o json dataset snapshots --dataset acme/ml/home"
        );
        assert_eq!(
            ok("snapshot-destroy acme/ml/home@ab12@monday"),
            "dataset snapshot-destroy --dataset acme/ml/home@ab12 --name monday"
        );
        assert_eq!(
            ok("rollback acme/ml/home@monday"),
            "dataset rollback --dataset acme/ml/home --name monday"
        );
        assert_eq!(
            ok("clone acme/ml/home@monday acme/dev/home-test"),
            "dataset clone --dataset acme/ml/home --name monday --target acme/dev/home-test --wait 86400"
        );
        // With the children (D539, D540); a list of a filesystem has them.
        assert_eq!(
            ok("snapshot -r acme/ml/home@monday"),
            "dataset snapshot --dataset acme/ml/home --name monday --recursive"
        );
        assert_eq!(
            ok("destroy -r acme/ml/home"),
            "dataset destroy --dataset acme/ml/home --recursive"
        );
        assert_eq!(
            ok("list -r acme/ml/home"),
            "dataset list --under acme/ml/home"
        );
        // And with them (#713): their properties, their snapshots deleted.
        assert_eq!(
            ok("get -r quota acme/ml/home"),
            "dataset get --dataset acme/ml/home --property quota --recursive"
        );
        assert_eq!(
            ok("snapshot-destroy -r acme/ml/home@monday"),
            "dataset snapshot-destroy --dataset acme/ml/home --name monday --recursive"
        );
        assert_eq!(
            ok("flatten acme/dev/home-test"),
            "dataset flatten --dataset acme/dev/home-test --wait 86400"
        );
        assert_eq!(
            ok("mount -o ro,meta=127.0.0.1:7000 -o json acme/ml/home /mnt/h"),
            "-o json dataset mount --dataset acme/ml/home --mountpoint /mnt/h \
             --mount-option ro --mount-option meta=127.0.0.1:7000"
        );
        for bad in [
            "",
            "snapshot acme/ml/home",
            "snapshot acme/ml/home@",
            "snapshots",
            "snapshot-destroy acme/ml/home",
            "snapshot-destroy @monday",
            "rollback acme/ml/home",
            "rollback acme/ml/home@monday extra",
            "clone acme/ml/home@monday",
            "clone acme/ml/home acme/dev/x",
            "flatten",
            "flatten a b",
            "rollback -r acme/ml/home@monday",
            "clone -r acme/ml/home@monday acme/dev/x",
            "destroy",
            "destroy a b",
            "mount acme/ml/home",
            "list -o pool=1",
            "create -t filesystem acme/ml/home",
            "get acme",
            "set acme/ml",
            "set quota acme/ml",
            "inherit quota=1 acme",
            "get -t volume all acme",
            "list -t disk",
            "list a b",
            "--frobnicate list",
            "--api",
        ] {
            assert!(hsfs_args(&v(bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn children_mount_below_their_parent() {
        let fs = |id: &str, name: &str| pb::Dataset {
            id: id.into(),
            name: name.into(),
            kind: "filesystem".into(),
            ..Default::default()
        };
        let all = vec![
            fs("1", "acme/ml/home"),
            fs("3", "acme/ml/home/alice/work"),
            fs("2", "acme/ml/home/alice"),
            fs("4", "acme/ml/home/bob"),
            fs("5", "acme/ml/homes"),
            fs("6", "acme/dev/home/carol"),
        ];
        let got = child_mounts(&all, "1");
        let want = [("2", "alice"), ("4", "bob"), ("3", "alice/work")];
        assert_eq!(
            got,
            want.map(|(i, p)| (i.to_string(), p.to_string())).to_vec()
        );
        assert!(child_mounts(&all, "5").is_empty());
        assert!(child_mounts(&all, "9").is_empty());
    }

    #[test]
    fn every_rpc_has_a_command() {
        let dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../hyperstor-api/proto/hyperstor/v1"
        );
        let mut rpcs = Vec::new();
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.extension().is_some_and(|x| x == "proto") {
                rpcs.extend(rpcs_in(&std::fs::read_to_string(&p).unwrap()));
            }
        }
        assert!(rpcs.len() >= 15, "{rpcs:?}");
        let known: Vec<&str> = COMMANDS.iter().map(|(r, _)| *r).collect();
        let missing: Vec<&String> = rpcs
            .iter()
            .filter(|r| !known.contains(&r.as_str()))
            .collect();
        assert!(
            missing.is_empty(),
            "RPCs without a hsctl command (add one, and a row to COMMANDS): {missing:?}"
        );
        let stale: Vec<&&str> = known
            .iter()
            .filter(|r| !rpcs.iter().any(|x| x == *r))
            .collect();
        assert!(
            stale.is_empty(),
            "COMMANDS names RPCs the protos lack: {stale:?}"
        );
    }

    #[test]
    fn pg_objects_read_plainly() {
        let copy = |device: u32, state: pb::CopyState, digest: &str| pb::ObjectCopy {
            device,
            state: state.into(),
            digest: digest.into(),
            blocks: Some(1024),
            ..Default::default()
        };
        let r = pb::ListPgObjectsResponse {
            map_epoch: 42,
            devices: vec![3001, 1002],
            objects: 2,
            differing: 1,
            matched: 2,
            rows: vec![
                pb::PgObject {
                    namespace: 1,
                    name: "00".repeat(24),
                    version: 1,
                    chunk: pb::VolumeChunk {
                        lineage: "ab".repeat(16),
                        chunk: 3,
                        offset: 12 << 20,
                        volumes: vec![pb::ChunkVolume {
                            id: "ab".repeat(16),
                            name: "db-disk".into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }
                    .into(),
                    copies: vec![
                        copy(3001, pb::CopyState::COPY_STATE_PRESENT, "00000000000000aa"),
                        copy(1002, pb::CopyState::COPY_STATE_DAMAGED, ""),
                    ],
                    differ: true,
                    ..Default::default()
                },
                pb::PgObject {
                    namespace: 2,
                    name: "6b6579".into(),
                    version: 0,
                    copies: vec![
                        copy(3001, pb::CopyState::COPY_STATE_PRESENT, "01"),
                        copy(1002, pb::CopyState::COPY_STATE_UNSPECIFIED, ""),
                    ],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let t = pg_objects_text(3, 188, &r);
        assert!(t.starts_with("PG 3.188, map epoch 42: devices 3001, 1002 (primary first); 2 object(s), 1 differing\n"), "{t}");
        assert!(
            t.contains(&format!(
                "* volume db-disk ({}) chunk 3 at 12582912, version 1\n",
                "ab".repeat(16)
            )),
            "{t}"
        );
        assert!(t.contains("    device 3001: digest 00000000000000aa, 1024 blocks\n    device 1002: damaged, 1024 blocks\n"), "{t}");
        assert!(t.contains("  namespace 2 name 6b6579, version 0\n"), "{t}");
        assert!(t.contains("    device 1002: unknown, 1024 blocks\n"), "{t}");
        assert!(!t.contains("rows shown"), "{t}");
    }

    #[test]
    fn scrub_status_and_pgs_read_plainly() {
        assert_eq!(span_text(45), "45s");
        assert_eq!(span_text(3600), "60m");
        assert_eq!(span_text(5 * 3600), "5h");
        assert_eq!(span_text(9 * 86_400), "9d");
        let status = pb::GetScrubStatusResponse {
            pools: vec![pb::PoolScrub {
                pool: 1,
                name: "vol".into(),
                settings: pb::ScrubSettings {
                    hours: 24,
                    deep_every: 7,
                    ..Default::default()
                }
                .into(),
                pg_count: 64,
                oldest_light_secs: 30 * 3600,
                oldest_deep_secs: 9 * 86_400,
                overdue: 12,
                overdue_pgs: vec!["1.3".into(), "1.9".into()],
                week: pb::ScrubTotals {
                    scrubs: 448,
                    compared: 9000,
                    holes_repaired: 2,
                    ..Default::default()
                }
                .into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let t = scrub_status_text(&status);
        assert!(
            t.contains("1      vol             64    24h   1/7     30h      9d       12"),
            "{t}"
        );
        assert!(t.contains("448 scrubs, 9000 objects compared"), "{t}");
        assert!(t.contains("pool vol: overdue 1.3, 1.9, and 10 more"), "{t}");

        let now = 1_000_000;
        let pgs = pb::ListPgScrubsResponse {
            pgs: vec![
                pb::PgScrubs {
                    pg: 0,
                    light: pb::PgScrubReport {
                        at: now - 3 * 3600,
                        compared: 40,
                        ..Default::default()
                    }
                    .into(),
                    deep: pb::PgScrubReport {
                        at: now - 2 * 86_400,
                        damaged: 1,
                        ..Default::default()
                    }
                    .into(),
                    finding: pb::PgScrubReport {
                        at: now - 2 * 86_400,
                        damaged: 1,
                        deep: true,
                        ..Default::default()
                    }
                    .into(),
                    ..Default::default()
                },
                // Its last scrub is its finding: shown once.
                pb::PgScrubs {
                    pg: 2,
                    deep: pb::PgScrubReport {
                        at: now - 60,
                        unresolved: 1,
                        ..Default::default()
                    }
                    .into(),
                    finding: pb::PgScrubReport {
                        at: now - 60,
                        unresolved: 1,
                        deep: true,
                        ..Default::default()
                    }
                    .into(),
                    ..Default::default()
                },
                pb::PgScrubs {
                    pg: 1,
                    overdue: "light".into(),
                    skipped: 2,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let t = pg_scrubs_text(1, &pgs, now);
        assert!(
            t.contains("1.0            3h ago     2d ago  -        -; earlier, deep scrub 2d ago: 1 damaged\n"),
            "{t}"
        );
        assert!(t.contains("1 unresolved\n"), "{t}");
        assert!(!t.contains("earlier, deep scrub 60s"), "{t}");
        assert!(
            t.contains(
                "1.1             never      never  light    - (holes unchecked 2 times running)"
            ),
            "{t}"
        );
    }

    #[test]
    fn ago_durations() {
        assert_eq!(parse_ago("90"), Some(90));
        assert_eq!(parse_ago("30m"), Some(1800));
        assert_eq!(parse_ago("2h"), Some(7200));
        assert_eq!(parse_ago("7d"), Some(604_800));
        assert_eq!(parse_ago("1w"), None);
        assert_eq!(parse_ago("h"), None);
    }

    #[test]
    fn yaml_and_times() {
        let v = serde_json::json!({
            "id": "0a1b", "n": 3, "ok": true, "list": [1, 2], "empty": [],
            "ops": [{"id": "x", "done": 2}], "nested": {"a": "007"}
        });
        let y = to_yaml(&v);
        assert!(y.contains("id: \"0a1b\"\n"), "{y}");
        assert!(y.contains("n: 3\n"), "{y}");
        assert!(y.contains("list:\n  - 1\n  - 2\n"), "{y}");
        assert!(y.contains("empty: []\n"), "{y}");
        assert!(y.contains("ops:\n  - done: 2\n    id: \"x\"\n"), "{y}");
        assert!(
            y.contains("nested:\n  a: \"007\"\n"),
            "a string stays a string: {y}"
        );
        assert_eq!(utc(0), "1970-01-01 00:00");
        assert_eq!(utc(951_782_400 + 3_661), "2000-02-29 01:01");
        assert_eq!(utc(1_792_454_400), "2026-10-20 00:00");
    }

    #[test]
    fn tables_list_every_device_and_pool() {
        let s = status(false);
        let n = nodes_text(&s);
        assert_eq!(n.lines().count(), 4, "{n}");
        assert!(n.contains("127.0.0.1:9102"));
        assert!(
            n.lines().nth(1).unwrap().contains(" - "),
            "no space reported: {n}"
        );
        let mut with = s.clone();
        with.nodes[0].devices[0].total_bytes = Some(4 << 30);
        with.nodes[0].devices[0].free_bytes = Some(1 << 29);
        // A node's host name, once reported (D348).
        with.nodes[0].host = "storage-a".into();
        let n = nodes_text(&with);
        assert!(
            n.lines().nth(1).unwrap().starts_with("0     storage-a "),
            "{n}"
        );
        // No format reported: a blank column (D274).
        assert!(n.contains("0.5G       4.0G        in"), "{n}");
        // A weight an operator set is marked (D158).
        with.nodes[0].devices[0].weight = 0.25;
        with.nodes[0].devices[0].weight_fixed = true;
        let n = nodes_text(&with);
        assert!(n.contains(" 0.2500* ") && n.lines().count() == 5, "{n}");
        let p = pools_text(&s);
        assert!(p.contains("replicated"), "{p}");
        // A pool's classes, then its devices added and removed (D180).
        let mut edited = s.clone();
        edited.pools[0].classes = vec!["nvme".into()];
        edited.pools[0].added_devices = vec![7];
        edited.pools[0].removed_devices = vec![2, 3];
        edited.pools[0].mixed_kinds = true;
        let p = pools_text(&edited);
        assert!(p.contains(" nvme+7-2-3!\n"), "{p}");
        // Past a threshold, and which device (D27).
        edited.pools[0].fullness = "full".into();
        edited.pools[0].fullest_device = Some(2);
        assert!(pools_text(&edited).contains(" nvme+7-2-3!  full (device 2)\n"));
        with.nodes[0].devices[0].fullness = "backfillfull".into();
        assert!(nodes_text(&with).contains("4.0G        in backfillfull"));
        // Its format, and that it is asked to convert (D274).
        with.nodes[0].devices[0].format = Some(1);
        with.nodes[0].devices[0].upgrade_asked = true;
        let n = nodes_text(&with);
        assert!(
            n.contains("4.0G 1>2    in") && n.contains(">2 converts to format 2"),
            "{n}"
        );
        let pgs = pgs_text(&pb::ListPgsResponse {
            pgs: vec![pb::Pg {
                pool: 1,
                pg: 2,
                epoch: 5,
                acting: vec![3, u32::MAX],
                up: vec![3, 4],
                ..Default::default()
            }],
            ..Default::default()
        });
        assert!(
            pgs.contains("1.2") && pgs.contains("[3,-]") && pgs.contains("[3,4]"),
            "{pgs}"
        );
        let mut states = vec![1; 70];
        states[65] = 4;
        let g = pg_grid_text(
            1,
            &pb::GetPgGridResponse {
                epoch: 9,
                states,
                ..Default::default()
            },
        );
        let lines: Vec<&str> = g.lines().collect();
        assert!(lines[0].starts_with("pool 1, map epoch 9"), "{g}");
        assert_eq!(lines[1], format!("     0  {}", ".".repeat(64)));
        assert_eq!(lines[2], "    64  .X....");
        let g = pg_grid_text(
            1,
            &pb::GetPgGridResponse {
                epoch: 9,
                states: vec![1; 4],
                usage: vec![0, 1, 128, 255],
                max_bytes: 4096,
                ..Default::default()
            },
        );
        let lines: Vec<&str> = g.lines().collect();
        assert!(lines[2].contains("the fullest PG, 4096 bytes"), "{g}");
        assert_eq!(lines[3], "     0  ?049");
    }

    #[test]
    fn token_files_hold_one_kind_of_credential() {
        assert_eq!(
            credential(" hst_abc\n"),
            Some(Credential::Mgmt("hst_abc".into()))
        );
        assert_eq!(
            credential("gxt_abc"),
            Some(Credential::Glidex("gxt_abc".into()))
        );
        assert_eq!(
            credential("eyJh.eyJz.c2ln"),
            Some(Credential::Access("eyJh.eyJz.c2ln".into()))
        );
        assert_eq!(credential("nothing"), None);
        assert_eq!(credential("a b.c.d"), None);
        let t = DirToken {
            directory: "https://id.acme.example/d/acme".into(),
            pin: None,
            cluster_id: "c1".into(),
            access_token: "a.b.c".into(),
            refresh_token: "r".into(),
            expires_at: 5,
        };
        assert_eq!(credential(&t.to_json()), Some(Credential::Directory(t)));
    }

    #[test]
    fn http_answers_read_whole_or_chunked() {
        let whole = b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\n{\"a\":1}";
        assert_eq!(
            parse_http(whole).unwrap(),
            (200, serde_json::json!({"a": 1}))
        );
        let chunked = b"HTTP/1.1 400 Bad\r\nTransfer-Encoding: chunked\r\n\r\n4\r\n{\"a\"\r\n3\r\n:2}\r\n0\r\n\r\n";
        assert_eq!(
            parse_http(chunked).unwrap(),
            (400, serde_json::json!({"a": 2}))
        );
        assert_eq!(
            parse_http(b"HTTP/1.1 204 No\r\n\r\n").unwrap().1,
            serde_json::Value::Null
        );
        assert!(parse_http(b"junk").is_err());
    }
}
