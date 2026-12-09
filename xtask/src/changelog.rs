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

use std::collections::HashMap;
use std::collections::HashSet;
use std::fs;
use std::path::Path;

const SECTION_ORDER: [&str; 4] = [
    "Breaking Changes",
    "New Features",
    "Bug Fixes",
    "Improvements",
];

#[derive(Debug)]
struct Block {
    title: String,
    body: String,
    subsections: Vec<(String, bool)>,
    breaking_body: String,
    has_dash_item: bool,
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

// Dated blocks up to and including this version predate the structural
// rules and stay exempt; Unreleased and every newer dated block are checked.
fn historical_cutoff() -> semver::Version {
    semver::Version::new(0, 8, 0)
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

    let definitions = reference_definitions(content);
    for block in &blocks {
        if block.title == "Unreleased" || is_newer_than_cutoff(&block.title) {
            violations.extend(check_block_structure(block, &definitions));
        }
    }
    for block in &blocks {
        violations.extend(check_links(&block.body, root, content, &definitions));
    }
    violations
}

fn is_newer_than_cutoff(title: &str) -> bool {
    let Some(token) = title.split_whitespace().next() else {
        return false;
    };
    let Some(version) = token.strip_prefix('v') else {
        return false;
    };
    semver::Version::parse(version).is_ok_and(|parsed| parsed > historical_cutoff())
}

fn check_block_structure(block: &Block, definitions: &HashMap<String, String>) -> Vec<String> {
    let mut violations = Vec::new();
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
    if block.has_dash_item {
        violations.push(format!(
            "CHANGELOG.md: `## {}` uses `-` list items; use `*` bullets",
            block.title
        ));
    }
    if block
        .subsections
        .iter()
        .any(|(title, _)| title == "Breaking Changes")
        && !breaking_body_links_migration(&block.breaking_body, definitions)
    {
        violations.push(format!(
            "CHANGELOG.md: `## {}` Breaking Changes has no relative link to a migration guide under `scopedb-client/docs/`",
            block.title
        ));
    }
    violations
}

fn breaking_body_links_migration(body: &str, definitions: &HashMap<String, String>) -> bool {
    link_destinations(body, definitions).iter().any(|dest| {
        if dest.starts_with("http://")
            || dest.starts_with("https://")
            || dest.starts_with("mailto:")
        {
            return false;
        }
        let path = dest.split('#').next().unwrap_or(dest);
        let Some(rest) = path.strip_prefix("scopedb-client/docs/") else {
            return false;
        };
        rest.starts_with("migration-") && rest.ends_with(".md") && !rest.contains('/')
    })
}

fn check_links(
    body: &str,
    root: &Path,
    self_content: &str,
    definitions: &HashMap<String, String>,
) -> Vec<String> {
    let mut violations = Vec::new();
    for dest in link_destinations(body, definitions) {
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
        {
            match fs::read_to_string(&target) {
                Ok(target_content) => {
                    if !heading_slugs(&target_content).contains(anchor) {
                        violations.push(format!(
                            "CHANGELOG.md: link `{dest}` has no matching heading in `{path}`"
                        ));
                    }
                }
                Err(err) => violations.push(format!(
                    "CHANGELOG.md: link `{dest}` target `{path}` cannot be read: {err}"
                )),
            }
        }
    }
    violations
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
    let migration_attrs = migration_module_attrs(&lib_content);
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
            if !migration_attrs.contains(&include) {
                violations.push(format!(
                    "scopedb-client/docs/{name}: not included by the migration module in scopedb-client/src/lib.rs"
                ));
            }
        }
    }
    violations
}

// The `#[doc = include_str!(...)]` attributes immediately above
// `pub mod migration`; comments or attributes elsewhere do not count.
fn migration_module_attrs(lib_content: &str) -> String {
    let lines: Vec<&str> = lib_content.lines().collect();
    let Some(module_index) = lines
        .iter()
        .position(|line| line.trim_start().starts_with("pub mod migration"))
    else {
        return String::new();
    };
    let mut attrs: Vec<&str> = Vec::new();
    for line in lines[..module_index].iter().rev() {
        let trimmed = line.trim();
        if trimmed.starts_with("#[") {
            attrs.push(line);
        } else if trimmed.is_empty() || trimmed.starts_with("//") {
            continue;
        } else {
            break;
        }
    }
    attrs.concat()
}

fn split_blocks(content: &str) -> Vec<Block> {
    let mut blocks: Vec<Block> = Vec::new();
    for line in visible_lines(content) {
        if let Some(title) = line.strip_prefix("## ") {
            blocks.push(Block {
                title: title.trim().to_owned(),
                body: String::new(),
                subsections: Vec::new(),
                breaking_body: String::new(),
                has_dash_item: false,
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
        } else {
            if line.starts_with("* ") {
                mark_nonempty(block);
            }
            if line.starts_with("- ") {
                mark_nonempty(block);
                block.has_dash_item = true;
            }
            if block
                .subsections
                .last()
                .is_some_and(|(title, _)| title == "Breaking Changes")
            {
                block.breaking_body.push_str(line);
                block.breaking_body.push('\n');
            }
        }
    }
    blocks
}

fn fence_run(trimmed: &str) -> Option<(char, usize, &str)> {
    let ch = trimmed.chars().next()?;
    if ch != '`' && ch != '~' {
        return None;
    }
    let len = trimmed.chars().take_while(|c| *c == ch).count();
    if len < 3 {
        return None;
    }
    Some((ch, len, &trimmed[len..]))
}

fn mark_nonempty(block: &mut Block) {
    if let Some((_, nonempty)) = block.subsections.last_mut() {
        *nonempty = true;
    }
}

fn link_destinations(text: &str, definitions: &HashMap<String, String>) -> Vec<String> {
    let mut destinations = Vec::new();
    for line in visible_lines(text) {
        let line = strip_inline_code(line);
        destinations.extend(inline_destinations(&line));
        destinations.extend(reference_destinations(&line, definitions));
    }
    destinations
}

fn reference_definitions(content: &str) -> HashMap<String, String> {
    let mut definitions = HashMap::new();
    for line in visible_lines(content) {
        let line = strip_inline_code(line);
        if let Some((label, dest)) = reference_definition(&line) {
            definitions.insert(label.to_ascii_lowercase(), dest);
        }
    }
    definitions
}

fn visible_lines(text: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let mut fence: Option<(char, usize)> = None;
    for line in text.lines() {
        let marker = fence_run(line.trim_start());
        match fence {
            None => {
                if let Some((ch, len, _)) = marker {
                    fence = Some((ch, len));
                } else {
                    lines.push(line);
                }
            }
            Some((ch, len)) => {
                if let Some((marker_ch, mlen, rest)) = marker
                    && marker_ch == ch
                    && mlen >= len
                    && rest.trim().is_empty()
                {
                    fence = None;
                }
            }
        }
    }
    lines
}

fn strip_inline_code(line: &str) -> String {
    let mut result = String::new();
    let mut rest = line;
    while let Some(start) = rest.find('`') {
        result.push_str(&rest[..start]);
        let run = rest[start..].chars().take_while(|ch| *ch == '`').count();
        let closing = rest[start + run..].find(&"`".repeat(run));
        match closing {
            Some(end) => rest = &rest[start + run + end + run..],
            None => {
                rest = &rest[start + run..];
                break;
            }
        }
    }
    result.push_str(rest);
    result
}

fn reference_definition(line: &str) -> Option<(String, String)> {
    let rest = line.trim_start().strip_prefix('[')?;
    let (label, after) = rest.split_once("]:")?;
    let dest = after.split_whitespace().next()?;
    Some((label.to_owned(), dest.to_owned()))
}

fn inline_destinations(line: &str) -> Vec<String> {
    let mut destinations = Vec::new();
    let mut rest = line;
    while let Some(start) = rest.find("](") {
        rest = rest[start + 2..].trim_start();
        if rest.starts_with('<')
            && let Some(end) = rest.find('>')
        {
            destinations.push(rest[1..end].to_owned());
            rest = &rest[end + 1..];
            continue;
        }
        match rest.find(|ch: char| ch.is_whitespace() || ch == ')') {
            Some(end) => {
                destinations.push(rest[..end].to_owned());
                rest = &rest[end..];
            }
            None => break,
        }
    }
    destinations
}

fn reference_destinations(line: &str, definitions: &HashMap<String, String>) -> Vec<String> {
    let mut destinations = Vec::new();
    let mut rest = line;
    while let Some(start) = rest.find("][") {
        let label_start = start + 2;
        let Some(end) = rest[label_start..].find(']') else {
            break;
        };
        let explicit = &rest[label_start..label_start + end];
        let label = if explicit.is_empty() {
            let text_start = rest[..start].rfind('[').map(|index| index + 1);
            text_start.map_or("", |index| &rest[index..start])
        } else {
            explicit
        };
        if let Some(dest) = definitions.get(&label.to_ascii_lowercase()) {
            destinations.push(dest.clone());
        }
        rest = &rest[label_start + end + 1..];
    }
    destinations
}

fn heading_slugs(content: &str) -> HashSet<String> {
    let mut slugs = HashSet::new();
    for line in visible_lines(content) {
        let hashes = line.chars().take_while(|ch| *ch == '#').count();
        if (1..=6).contains(&hashes) && line[hashes..].starts_with([' ', '\t']) {
            slugs.insert(slug(line[hashes..].trim()));
        }
    }
    slugs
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
            Self::with_contents(changelog, migration_files, &[], lib_rs)
        }

        fn with_contents(
            changelog: &str,
            migration_files: &[&str],
            migration_contents: &[&str],
            lib_rs: &str,
        ) -> Self {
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
            for (index, name) in migration_files.iter().enumerate() {
                let body = migration_contents
                    .get(index)
                    .copied()
                    .unwrap_or("# Upgrade heading\n");
                fs::write(docs.join(name), body).unwrap();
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

    fn wiring(names: &[&str]) -> String {
        let attrs: Vec<String> = names.iter().map(|name| include(name)).collect();
        format!("{}\npub mod migration {{}}", attrs.join("\n"))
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
* Historical order at the cutoff is exempt.\n";
        let fixture = Fixture::new(
            changelog,
            &["migration-0.8.md", "migration-0.9.md"],
            &wiring(&["migration-0.8.md", "migration-0.9.md"]),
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
            &wiring(&["migration-0.9.md"]),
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
    fn inline_code_and_fenced_headings_do_not_create_links_or_anchors() {
        let migration = "# Upgrade heading\n\n```rust\n# async fn example() {}\n```rust\n# still fenced heading\n```\n";
        let changelog = "\
## Unreleased\n\n\
### Bug Fixes\n\n\
* Regression sample `arr[0](x)` is not a link.\n\
* See [bad anchor](scopedb-client/docs/migration-0.9.md#async-fn-example) and [also bad](scopedb-client/docs/migration-0.9.md#still-fenced-heading).\n";
        let fixture = Fixture::with_contents(
            changelog,
            &["migration-0.9.md"],
            &[migration],
            &wiring(&["migration-0.9.md"]),
        );
        let violations = fixture.violations();
        assert_eq!(violations.len(), 2, "{violations:?}");
        assert!(
            violations.iter().all(|v| v.contains("no matching heading")),
            "{violations:?}"
        );
    }

    #[test]
    fn breaking_without_migration_link_reported_in_unreleased_and_newer_blocks() {
        let changelog = "\
## Unreleased\n\n\
### Breaking Changes\n\n\
* Change the thing.\n\n\
## v0.9.0 (2026-02-01)\n\n\
### Breaking Changes\n\n\
* Newer change.\n\n\
## v0.8.0 (2026-01-01)\n\n\
### Breaking Changes\n\n\
* Cutoff change is exempt.\n\n\
## v0.7.0 (2025-01-01)\n\n\
### Breaking Changes\n\n\
* Historical change without a guide predates the rule.\n";
        let fixture = Fixture::new(changelog, &[], "");
        let violations = fixture.violations();
        assert_eq!(
            violations
                .iter()
                .filter(|v| v.contains("no relative link to a migration guide"))
                .count(),
            2,
            "{violations:?}"
        );
    }

    #[test]
    fn migration_link_in_other_subsection_does_not_satisfy_breaking() {
        let changelog = "\
## Unreleased\n\n\
### Breaking Changes\n\n\
* Change the thing.\n\n\
### New Features\n\n\
* See [Upgrade from 0.8 to 0.9](scopedb-client/docs/migration-0.9.md).\n";
        let fixture = Fixture::new(
            changelog,
            &["migration-0.9.md"],
            &wiring(&["migration-0.9.md"]),
        );
        let violations = fixture.violations();
        assert!(
            violations
                .iter()
                .any(|v| v.contains("no relative link to a migration guide")),
            "{violations:?}"
        );
    }

    #[test]
    fn external_migration_url_does_not_satisfy_breaking() {
        let changelog = "\
## Unreleased\n\n\
### Breaking Changes\n\n\
* Change the thing. See [guide](https://example.com/scopedb-client/docs/migration-0.9.md).\n";
        let fixture = Fixture::new(changelog, &[], "");
        let violations = fixture.violations();
        assert!(
            violations
                .iter()
                .any(|v| v.contains("no relative link to a migration guide")),
            "{violations:?}"
        );
    }

    #[test]
    fn reference_link_satisfies_breaking() {
        let changelog = "\
## Unreleased\n\n\
### Breaking Changes\n\n\
* Change the thing. See [Upgrade guide][migration-0.9].\n\n\
## v0.8.0 (2026-01-01)\n\n\
### Bug Fixes\n\n\
* Old fix.\n\n\
[migration-0.9]: scopedb-client/docs/migration-0.9.md#upgrade-heading\n";
        let fixture = Fixture::new(
            changelog,
            &["migration-0.9.md"],
            &wiring(&["migration-0.9.md"]),
        );
        assert_eq!(fixture.violations(), Vec::<String>::new());
    }

    #[test]
    fn end_of_file_definition_broken_link_reported() {
        let changelog = "\
## Unreleased\n\n\
### Bug Fixes\n\n\
* See [missing guide][migration-9.9].\n\n\
## v0.8.0 (2026-01-01)\n\n\
### Bug Fixes\n\n\
* Old fix.\n\n\
[migration-9.9]: scopedb-client/docs/migration-9.9.md\n";
        let fixture = Fixture::new(changelog, &[], "");
        let violations = fixture.violations();
        assert!(
            violations
                .iter()
                .any(|v| v.contains("broken relative link")),
            "{violations:?}"
        );
    }

    #[test]
    fn migration_wiring_skips_plain_comments() {
        let changelog = "## Unreleased\n";
        let lib_rs = format!(
            "{}\n// Explains the next guide.\n{}\npub mod migration {{}}",
            include("migration-0.8.md"),
            include("migration-0.9.md")
        );
        let fixture = Fixture::new(
            changelog,
            &["migration-0.8.md", "migration-0.9.md"],
            &lib_rs,
        );
        assert_eq!(fixture.violations(), Vec::<String>::new());
    }

    #[test]
    fn newer_dated_block_structure_reported() {
        let changelog = "\
## Unreleased\n\n\
## v0.9.0 (2026-02-01)\n\n\
### Improvements\n\n\
- Dash bullet.\n\n\
### Bug Fixes\n";
        let fixture = Fixture::new(changelog, &[], "");
        let violations = fixture.violations();
        assert!(
            violations.iter().any(|v| v.contains("out of order")),
            "{violations:?}"
        );
        assert!(
            violations.iter().any(|v| v.contains("is empty")),
            "{violations:?}"
        );
        assert!(
            violations.iter().any(|v| v.contains("uses `-` list items")),
            "{violations:?}"
        );
    }

    #[test]
    fn misplaced_unreleased_reported() {
        let changelog = "## v0.9.0 (2026-01-01)\n\n### Bug Fixes\n\n* Fix.\n\n## Unreleased\n\n### Improvements\n\n* Something.\n\n### Bug Fixes\n\n* Something else.\n";
        let fixture = Fixture::new(changelog, &[], "");
        let violations = fixture.violations();
        assert!(
            violations
                .iter()
                .any(|v| v.contains("first `##` heading must be `## Unreleased`")),
            "{violations:?}"
        );
        assert!(
            violations.iter().any(|v| v.contains("out of order")),
            "{violations:?}"
        );
    }

    #[test]
    fn unwired_migration_file_reported() {
        let changelog = "## Unreleased\n";
        let commented =
            "// #[doc = include_str!(\"../docs/migration-0.9.md\")]\npub mod migration {}";
        let fixture = Fixture::new(changelog, &["migration-0.9.md"], commented);
        let violations = fixture.violations();
        assert!(
            violations.iter().any(|v| v.contains("not included")),
            "{violations:?}"
        );
    }
}
