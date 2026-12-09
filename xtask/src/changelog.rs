// Copyright 2024 ScopeDB, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashSet;
use std::fs;
use std::path::Path;

const SECTION_ORDER: [&str; 4] = [
    "Breaking Changes",
    "New Features",
    "Bug Fixes",
    "Improvements",
];

struct Block {
    title: String,
    body: String,
    subsections: Vec<(String, bool)>,
}

pub fn check_workspace(root: &Path) -> Vec<String> {
    let mut violations = Vec::new();
    let changelog_path = root.join("CHANGELOG.md");
    match fs::read_to_string(&changelog_path) {
        Ok(content) => violations.extend(check_changelog(&content, root)),
        Err(err) => violations.push(format!("CHANGELOG.md: cannot read: {err}")),
    }
    violations.extend(check_migration_wiring(root));
    violations
}

fn check_changelog(content: &str, root: &Path) -> Vec<String> {
    let mut violations = Vec::new();
    let blocks = split_blocks(content);
    let titles: Vec<&str> = blocks.iter().map(|block| block.title.as_str()).collect();
    if titles.first() != Some(&"Unreleased") {
        violations.push(format!(
            "CHANGELOG.md: first `##` heading must be `## Unreleased`, found {:?}",
            titles.first()
        ));
    }
    if titles
        .iter()
        .filter(|title| **title == "Unreleased")
        .count()
        != 1
    {
        violations.push("CHANGELOG.md: `## Unreleased` must appear exactly once".to_owned());
    }

    if let Some(unreleased) = blocks.first() {
        check_block_structure(unreleased, true, &mut violations);
    }
    // The release gate also applies to the latest dated block; older blocks
    // are historical record and stay exempt from structural rules.
    if let Some(latest) = blocks.get(1) {
        check_block_structure(latest, false, &mut violations);
    }
    for block in &blocks {
        check_links(&block.body, root, content, &mut violations);
    }
    violations
}

fn check_block_structure(block: &Block, ordered: bool, violations: &mut Vec<String>) {
    if ordered {
        let mut last_index: Option<usize> = None;
        for (title, _) in &block.subsections {
            match SECTION_ORDER.iter().position(|name| name == title) {
                Some(index) => {
                    if last_index.is_some_and(|last| index <= last) {
                        violations.push(format!(
                            "CHANGELOG.md: `## {}` subsections out of order at `{title}` (expected Breaking Changes, New Features, Bug Fixes, Improvements)",
                            block.title
                        ));
                    }
                    last_index = Some(index);
                }
                None => violations.push(format!(
                    "CHANGELOG.md: `## {}` has unknown subsection `{title}`",
                    block.title
                )),
            }
        }
        for (title, nonempty) in &block.subsections {
            if !nonempty {
                violations.push(format!(
                    "CHANGELOG.md: `## {}` subsection `{title}` is empty",
                    block.title
                ));
            }
        }
    }
    if block
        .subsections
        .iter()
        .any(|(title, _)| title == "Breaking Changes")
        && !block_links_migration(&block.body)
    {
        violations.push(format!(
            "CHANGELOG.md: `## {}` has Breaking Changes but no link to a migration guide",
            block.title
        ));
    }
}

fn block_links_migration(body: &str) -> bool {
    link_destinations(body).iter().any(|dest| {
        let path = dest.split('#').next().unwrap_or(dest);
        let name = path.rsplit('/').next().unwrap_or(path);
        name.starts_with("migration-") && name.ends_with(".md")
    })
}

fn check_links(body: &str, root: &Path, self_content: &str, violations: &mut Vec<String>) {
    for dest in link_destinations(body) {
        if dest.is_empty()
            || dest.starts_with("http://")
            || dest.starts_with("https://")
            || dest.starts_with("mailto:")
        {
            continue;
        }
        let (path, anchor) = match dest.split_once('#') {
            Some((path, anchor)) => (path, Some(anchor)),
            None => (dest.as_str(), None),
        };
        if path.is_empty() {
            if let Some(anchor) = anchor
                && !heading_slugs(self_content).contains(anchor)
            {
                violations.push(format!(
                    "CHANGELOG.md: link `#{anchor}` has no matching heading"
                ));
            }
            continue;
        }
        let target = root.join(path);
        if !target.is_file() {
            violations.push(format!("CHANGELOG.md: broken relative link `{dest}`"));
            continue;
        }
        if let Some(anchor) = anchor
            && !anchor.is_empty()
            && target.extension().is_some_and(|ext| ext == "md")
            && let Ok(target_content) = fs::read_to_string(&target)
            && !heading_slugs(&target_content).contains(anchor)
        {
            violations.push(format!(
                "CHANGELOG.md: link `{dest}` has no matching heading in `{path}`"
            ));
        }
    }
}

fn check_migration_wiring(root: &Path) -> Vec<String> {
    let mut violations = Vec::new();
    let docs_dir = root.join("scopedb-client/docs");
    let lib_rs = root.join("scopedb-client/src/lib.rs");
    let Ok(lib_content) = fs::read_to_string(&lib_rs) else {
        return vec![format!(
            "{}: cannot read lib.rs for migration wiring check",
            lib_rs.display()
        )];
    };
    let Ok(entries) = fs::read_dir(&docs_dir) else {
        return vec![format!(
            "{}: cannot read migration docs directory",
            docs_dir.display()
        )];
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("migration-") && name.ends_with(".md") {
            let include = format!("include_str!(\"../docs/{name}\")");
            if !lib_content.contains(&include) {
                violations.push(format!(
                    "scopedb-client/docs/{name}: not included by the migration module in scopedb-client/src/lib.rs"
                ));
            }
        }
    }
    violations
}

fn split_blocks(content: &str) -> Vec<Block> {
    let mut blocks: Vec<Block> = Vec::new();
    for line in content.lines() {
        if let Some(title) = line.strip_prefix("## ") {
            blocks.push(Block {
                title: title.trim().to_owned(),
                body: String::new(),
                subsections: Vec::new(),
            });
            continue;
        }
        let Some(block) = blocks.last_mut() else {
            continue;
        };
        block.body.push_str(line);
        block.body.push('\n');
        if let Some(title) = line.strip_prefix("### ") {
            block.subsections.push((title.trim().to_owned(), false));
        } else if line.starts_with("* ")
            && let Some((_, nonempty)) = block.subsections.last_mut()
        {
            *nonempty = true;
        }
    }
    blocks
}

fn link_destinations(text: &str) -> Vec<String> {
    let mut destinations = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find("](") {
        rest = &rest[start + 2..];
        if let Some(end) = rest.find(')') {
            destinations.push(rest[..end].trim().to_owned());
            rest = &rest[end + 1..];
        } else {
            break;
        }
    }
    destinations
}

fn heading_slugs(content: &str) -> HashSet<String> {
    content
        .lines()
        .filter_map(|line| line.strip_prefix('#'))
        .map(|heading| slug(heading.trim_matches('#').trim()))
        .collect()
}

fn slug(heading: &str) -> String {
    let mut slug = String::new();
    for ch in heading.chars() {
        match ch {
            '`' => {}
            'a'..='z' | '0'..='9' | '-' | '_' => slug.push(ch),
            'A'..='Z' => slug.push(ch.to_ascii_lowercase()),
            ' ' => slug.push('-'),
            _ => {}
        }
    }
    slug
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    struct Fixture {
        root: PathBuf,
    }

    impl Fixture {
        fn new(changelog: &str, migration_files: &[&str], lib_rs: &str) -> Self {
            let id = COUNTER.fetch_add(1, Ordering::SeqCst);
            let root = std::env::temp_dir().join(format!(
                "scopedb-changelog-lint-test-{}-{id}",
                std::process::id()
            ));
            let docs = root.join("scopedb-client/docs");
            let src = root.join("scopedb-client/src");
            fs::create_dir_all(&docs).unwrap();
            fs::create_dir_all(&src).unwrap();
            fs::write(root.join("CHANGELOG.md"), changelog).unwrap();
            for name in migration_files {
                fs::write(docs.join(name), "# Upgrade heading\n").unwrap();
            }
            fs::write(src.join("lib.rs"), lib_rs).unwrap();
            Self { root }
        }

        fn violations(&self) -> Vec<String> {
            check_workspace(&self.root)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn include(name: &str) -> String {
        format!("#[doc = include_str!(\"../docs/{name}\")]")
    }

    #[test]
    fn valid_changelog_passes() {
        let changelog = "\
# Changelog\n\n\
## Unreleased\n\n\
### Breaking Changes\n\n\
* Change the thing. See [Upgrade from 0.8 to 0.9](scopedb-client/docs/migration-0.9.md#upgrade-heading).\n\n\
### Bug Fixes\n\n\
* Fix the other thing.\n\n\
## v0.8.0 (2026-01-01)\n\n\
### Breaking Changes\n\n\
* Old change. See [Upgrade from 0.7 to 0.8](scopedb-client/docs/migration-0.8.md).\n\n\
### Improvements\n\n\
* Old improvement.\n\n\
### Bug Fixes\n\n\
* Historical order is exempt.\n";
        let fixture = Fixture::new(
            changelog,
            &["migration-0.8.md", "migration-0.9.md"],
            &format!(
                "{}\n{}",
                include("migration-0.8.md"),
                include("migration-0.9.md")
            ),
        );
        assert_eq!(fixture.violations(), Vec::<String>::new());
    }

    #[test]
    fn unreleased_order_violation_reported() {
        let changelog = "\
## Unreleased\n\n\
### Improvements\n\n\
* Something.\n\n\
### Bug Fixes\n\n\
* Something else.\n";
        let fixture = Fixture::new(changelog, &[], "");
        let violations = fixture.violations();
        assert!(
            violations.iter().any(|v| v.contains("out of order")),
            "{violations:?}"
        );
    }

    #[test]
    fn empty_unreleased_subsection_reported() {
        let changelog = "## Unreleased\n\n### Bug Fixes\n";
        let fixture = Fixture::new(changelog, &[], "");
        let violations = fixture.violations();
        assert!(
            violations.iter().any(|v| v.contains("is empty")),
            "{violations:?}"
        );
    }

    #[test]
    fn broken_link_and_anchor_reported() {
        let changelog = "\
## Unreleased\n\n\
### Bug Fixes\n\n\
* See [missing](scopedb-client/docs/migration-9.9.md) and [bad anchor](scopedb-client/docs/migration-0.9.md#no-such-heading).\n";
        let fixture = Fixture::new(
            changelog,
            &["migration-0.9.md"],
            &include("migration-0.9.md"),
        );
        let violations = fixture.violations();
        assert!(
            violations
                .iter()
                .any(|v| v.contains("broken relative link")),
            "{violations:?}"
        );
        assert!(
            violations.iter().any(|v| v.contains("no matching heading")),
            "{violations:?}"
        );
    }

    #[test]
    fn breaking_without_migration_link_reported_in_unreleased_and_latest() {
        let changelog = "\
## Unreleased\n\n\
### Breaking Changes\n\n\
* Change the thing.\n\n\
## v0.8.0 (2026-01-01)\n\n\
### Breaking Changes\n\n\
* Old change.\n\n\
## v0.7.0 (2025-01-01)\n\n\
### Breaking Changes\n\n\
* Historical change without a guide predates the rule.\n";
        let fixture = Fixture::new(changelog, &[], "");
        let violations = fixture.violations();
        assert_eq!(
            violations
                .iter()
                .filter(|v| v.contains("no link to a migration guide"))
                .count(),
            2,
            "{violations:?}"
        );
    }

    #[test]
    fn misplaced_unreleased_reported() {
        let changelog = "## v0.8.0 (2026-01-01)\n\n### Bug Fixes\n\n* Fix.\n";
        let fixture = Fixture::new(changelog, &[], "");
        let violations = fixture.violations();
        assert!(
            violations
                .iter()
                .any(|v| v.contains("first `##` heading must be `## Unreleased`")),
            "{violations:?}"
        );
    }

    #[test]
    fn unwired_migration_file_reported() {
        let changelog = "## Unreleased\n";
        let fixture = Fixture::new(changelog, &["migration-0.9.md"], "");
        let violations = fixture.violations();
        assert!(
            violations.iter().any(|v| v.contains("not included")),
            "{violations:?}"
        );
    }
}
