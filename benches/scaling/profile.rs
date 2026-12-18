//! Linux accounting, sampled only at phase boundaries. No privileged perf events.
use std::{collections::BTreeMap, fs};

#[derive(Default)]
pub struct Stats(BTreeMap<String, (usize, [u64; 3])>);
impl Stats {
    pub fn now() -> Self {
        let mut stats = Self::default();
        let Ok(tasks) = fs::read_dir("/proc/self/task") else {
            return stats;
        };
        for task in tasks.flatten() {
            let name = task.file_name().to_string_lossy().into_owned();
            let path = task.path();
            let comm = fs::read_to_string(path.join("comm")).unwrap_or_default();
            let role = if name == std::process::id().to_string() {
                0
            } else if comm.starts_with("gravel-") {
                1
            } else {
                2
            };
            let Ok(s) = fs::read_to_string(path.join("schedstat")) else {
                continue;
            };
            let mut vals = [0; 3];
            for (v, field) in vals.iter_mut().zip(s.split_whitespace()) {
                *v = field.parse().unwrap_or_default();
            }
            stats.0.insert(name, (role, vals));
        }
        stats
    }

    pub fn delta(&self) -> [u64; 9] {
        let mut total = [0; 9];
        for (id, (role, vals)) in Self::now().0 {
            let prior = self.0.get(&id).map(|s| s.1).unwrap_or_default();
            for j in 0..3 {
                total[3 * role + j] += vals[j].saturating_sub(prior[j]);
            }
        }
        total
    }
}
