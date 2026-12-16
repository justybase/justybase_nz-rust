//! Statement analysis and per-statement authorization for server-requested
//! external-table transfers.
//!
//! Mirrors the reference .NET [`ExternalTableSql`] classifier: only a
//! syntactically positioned `FROM EXTERNAL ... USING (... REMOTESOURCE ...)`
//! (load) or `CREATE EXTERNAL TABLE ... USING (... REMOTESOURCE ...)`
//! (unload) construct authorizes client paths. String literals, quoted
//! identifiers, dollar-quoted strings, line comments and nested block comments
//! are skipped by the tokenizer; an unterminated construct makes the
//! statement unparseable and fails closed.

use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};

use crate::error::NzError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokenKind {
    Word,
    String,
    Other,
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokenKind,
    value: String,
    start: usize,
    end: usize,
}

/// Result of classifying one SQL statement.
#[derive(Debug, Clone, Default)]
pub(crate) struct ExternalSqlAnalysis {
    #[allow(dead_code)]
    allows_transfer: bool,
    unparseable: bool,
    load_paths: Vec<String>,
    unload_paths: Vec<String>,
    log_directories: Vec<String>,
}

impl ExternalSqlAnalysis {
    pub(crate) fn none() -> Self {
        Self::default()
    }

    fn unparseable_analysis() -> Self {
        Self {
            allows_transfer: false,
            unparseable: true,
            load_paths: Vec::new(),
            unload_paths: Vec::new(),
            log_directories: Vec::new(),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn allows_transfer(&self) -> bool {
        self.allows_transfer && !self.unparseable
    }

    pub(crate) fn match_load_path_index(&self, server_path: &str) -> isize {
        if self.unparseable {
            return -1;
        }
        match_path_index(server_path, &self.load_paths)
    }

    pub(crate) fn match_unload_path_index(&self, server_path: &str) -> isize {
        if self.unparseable {
            return -1;
        }
        match_path_index(server_path, &self.unload_paths)
    }

    #[allow(dead_code)]
    pub(crate) fn matches_load_path(&self, server_path: &str) -> bool {
        self.match_load_path_index(server_path) >= 0
    }

    #[allow(dead_code)]
    pub(crate) fn matches_unload_path(&self, server_path: &str) -> bool {
        self.match_unload_path_index(server_path) >= 0
    }

    #[allow(dead_code)]
    pub(crate) fn matches_path(&self, server_path: &str) -> bool {
        self.matches_load_path(server_path) || self.matches_unload_path(server_path)
    }

    pub(crate) fn matches_log_directory(&self, server_log_directory: &str) -> bool {
        if self.unparseable {
            return false;
        }
        match_path_index(server_log_directory, &self.log_directories) >= 0
    }

    /// Whether any active construct declared a LOGDIR. A log transfer without
    /// a declared LOGDIR is drained and ignored rather than written.
    pub(crate) fn has_declared_log_directory(&self) -> bool {
        !self.unparseable && !self.log_directories.is_empty()
    }
}

fn is_windows_paths() -> bool {
    cfg!(windows)
}

fn equal_path(left: &str, right: &str) -> bool {
    if is_windows_paths() {
        left.to_lowercase() == right.to_lowercase()
    } else {
        left == right
    }
}

fn normalize_path(value: &str) -> Option<String> {
    let absolute = std::path::absolute(Path::new(value)).ok()?;
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    let mut text = normalized.to_string_lossy().into_owned();
    if normalized.file_name().is_some() {
        while text.len() > 1 && (text.ends_with('\\') || text.ends_with('/')) {
            text.pop();
        }
    }
    Some(text)
}

fn match_path_index(server_value: &str, declared: &[String]) -> isize {
    if server_value.is_empty() || declared.is_empty() {
        return -1;
    }
    for (index, candidate) in declared.iter().enumerate() {
        if equal_path(candidate, server_value) {
            return index as isize;
        }
        let normalized_candidate = normalize_path(candidate);
        let normalized_server = normalize_path(server_value);
        if let (Some(left), Some(right)) = (normalized_candidate, normalized_server) {
            if equal_path(&left, &right) {
                return index as isize;
            }
        }
    }
    -1
}

fn is_word(token: &Token, word: &str) -> bool {
    token.kind == TokenKind::Word && token.value.eq_ignore_ascii_case(word)
}

fn is_other(token: &Token, value: &str) -> bool {
    token.kind == TokenKind::Other && token.value == value
}

fn has_qualifier(tokens: &[Token], index: usize) -> bool {
    index > 0 && is_other(&tokens[index - 1], ".")
}

fn find_matching_paren(tokens: &[Token], open_index: usize) -> Option<usize> {
    let mut depth = 0i32;
    for (index, token) in tokens.iter().enumerate().skip(open_index) {
        if token.kind != TokenKind::Other {
            continue;
        }
        if token.value == "(" {
            depth += 1;
        } else if token.value == ")" {
            depth -= 1;
            if depth == 0 {
                return Some(index);
            }
        } else if token.value == ";" && depth == 1 {
            return None;
        }
    }
    None
}

fn find_char_sequence(haystack: &[char], needle: &[char], from: usize) -> Option<usize> {
    if needle.is_empty() || from >= haystack.len() {
        return None;
    }
    let last = haystack.len().checked_sub(needle.len())?;
    if from > last {
        return None;
    }
    (from..=last).find(|&start| haystack[start..start + needle.len()] == *needle)
}

fn tokenize(sql: &str) -> Option<Vec<Token>> {
    let chars: Vec<char> = sql.chars().collect();
    let length = chars.len();
    let mut tokens = Vec::new();
    let mut index = 0usize;

    while index < length {
        let current = chars[index];

        if current.is_whitespace() {
            index += 1;
            continue;
        }

        if current == '\'' {
            let start = index;
            index += 1;
            let mut value = String::new();
            let mut closed = false;
            while index < length {
                let ch = chars[index];
                if ch == '\'' {
                    if index + 1 < length && chars[index + 1] == '\'' {
                        value.push('\'');
                        index += 2;
                        continue;
                    }
                    index += 1;
                    closed = true;
                    break;
                }
                value.push(ch);
                index += 1;
            }
            if !closed {
                return None;
            }
            tokens.push(Token {
                kind: TokenKind::String,
                value,
                start,
                end: index,
            });
            continue;
        }

        if current == '"' {
            let start = index;
            index += 1;
            let mut closed = false;
            while index < length {
                if chars[index] == '"' {
                    if index + 1 < length && chars[index + 1] == '"' {
                        index += 2;
                        continue;
                    }
                    index += 1;
                    closed = true;
                    break;
                }
                index += 1;
            }
            if !closed {
                return None;
            }
            // A quoted identifier is never a keyword or a path literal.
            tokens.push(Token {
                kind: TokenKind::Other,
                value: String::new(),
                start,
                end: index,
            });
            continue;
        }

        if current == '-' && index + 1 < length && chars[index + 1] == '-' {
            index += 2;
            while index < length && chars[index] != '\n' {
                index += 1;
            }
            continue;
        }

        if current == '/' && index + 1 < length && chars[index + 1] == '*' {
            // Netezza/PostgreSQL block comments nest.
            index += 2;
            let mut depth = 1usize;
            while index < length && depth > 0 {
                if index + 1 < length && chars[index] == '/' && chars[index + 1] == '*' {
                    depth += 1;
                    index += 2;
                } else if index + 1 < length && chars[index] == '*' && chars[index + 1] == '/' {
                    depth -= 1;
                    index += 2;
                } else {
                    index += 1;
                }
            }
            if depth != 0 {
                return None;
            }
            continue;
        }

        if current == '$' {
            let start = index;
            let mut tag_end = index + 1;
            while tag_end < length && (chars[tag_end].is_alphanumeric() || chars[tag_end] == '_') {
                tag_end += 1;
            }
            if tag_end < length && chars[tag_end] == '$' {
                let tag: String = chars[index + 1..tag_end].iter().collect();
                let terminator: Vec<char> = format!("${tag}$").chars().collect();
                let content_start = tag_end + 1;
                let close = find_char_sequence(&chars, &terminator, content_start)?;
                let value: String = chars[content_start..close].iter().collect();
                let end = close + terminator.len();
                tokens.push(Token {
                    kind: TokenKind::String,
                    value,
                    start,
                    end,
                });
                index = end;
                continue;
            }
            // A bare '$' is not a token in the reference scanner.
            index += 1;
            continue;
        }

        if current.is_alphabetic() || current == '_' {
            let start = index;
            index += 1;
            while index < length
                && (chars[index].is_alphanumeric() || chars[index] == '_' || chars[index] == '$')
            {
                index += 1;
            }
            tokens.push(Token {
                kind: TokenKind::Word,
                value: chars[start..index].iter().collect(),
                start,
                end: index,
            });
            continue;
        }

        tokens.push(Token {
            kind: TokenKind::Other,
            value: current.to_string(),
            start: index,
            end: index + 1,
        });
        index += 1;
    }

    Some(tokens)
}

#[derive(Default)]
struct OptionValues {
    has_remote_source: bool,
    data_objects: Vec<String>,
    log_directories: Vec<String>,
}

fn read_option_value(
    chars: &[char],
    tokens: &[Token],
    mut index: usize,
    end: usize,
) -> Option<(String, usize)> {
    if index >= end {
        return None;
    }
    if is_other(&tokens[index], "=") {
        index += 1;
    }
    if index >= end {
        return None;
    }

    if tokens[index].kind == TokenKind::String {
        return Some((tokens[index].value.clone(), index + 1));
    }

    let start = tokens[index].start;
    let limit = tokens[end].start;
    let mut position = start;
    while position < limit {
        let ch = chars[position];
        if ch.is_whitespace() || matches!(ch, ')' | ',' | ';') {
            break;
        }
        position += 1;
    }
    if position <= start {
        return None;
    }
    let value: String = chars[start..position].iter().collect();
    let mut next = index + 1;
    while next < end && tokens[next].start < position {
        next += 1;
    }
    Some((value, next))
}

fn read_string_value(tokens: &[Token], mut index: usize, end: usize) -> Option<(String, usize)> {
    if index >= end {
        return None;
    }
    if is_other(&tokens[index], "=") || is_other(&tokens[index], "(") {
        index += 1;
    }
    if index >= end || tokens[index].kind != TokenKind::String {
        return None;
    }
    Some((tokens[index].value.clone(), index + 1))
}

fn parse_options(chars: &[char], tokens: &[Token], start: usize, end: usize) -> OptionValues {
    let mut options = OptionValues::default();
    let mut depth = 0i32;
    let mut index = start;
    while index < end {
        let token = &tokens[index];
        if token.kind == TokenKind::Other {
            if token.value == "(" {
                depth += 1;
            } else if token.value == ")" && depth > 0 {
                depth -= 1;
            }
            index += 1;
            continue;
        }
        if depth != 0 || token.kind != TokenKind::Word {
            index += 1;
            continue;
        }

        if is_word(token, "REMOTESOURCE") {
            options.has_remote_source = true;
        } else if is_word(token, "LOGDIR") {
            if let Some((value, next)) = read_option_value(chars, tokens, index + 1, end) {
                options.log_directories.push(value);
                index = next;
                continue;
            }
        } else if is_word(token, "DATAOBJECT") {
            if let Some((value, next)) = read_string_value(tokens, index + 1, end) {
                options.data_objects.push(value);
                index = next;
                continue;
            }
        }
        index += 1;
    }
    options
}

fn is_identifier_part(tokens: &[Token], index: usize) -> bool {
    let Some(token) = tokens.get(index) else {
        return false;
    };
    if token.kind == TokenKind::Word {
        return !is_word(token, "USING") && !is_word(token, "SAMEAS");
    }
    // Quoted identifier (the tokenizer emits an empty Other token).
    token.kind == TokenKind::Other && token.value.is_empty() && token.start < token.end
}

fn read_qualified_identifier(tokens: &[Token], cursor: &mut usize) -> bool {
    if !is_identifier_part(tokens, *cursor) {
        return false;
    }
    let mut next = *cursor + 1;
    while next < tokens.len() && is_other(&tokens[next], ".") {
        if !is_identifier_part(tokens, next + 1) {
            return false;
        }
        next += 2;
    }
    *cursor = next;
    true
}

fn skip_optional_column_list(tokens: &[Token], cursor: &mut usize) -> bool {
    if *cursor < tokens.len() && is_other(&tokens[*cursor], "(") {
        let Some(close) = find_matching_paren(tokens, *cursor) else {
            return false;
        };
        *cursor = close + 1;
    }
    true
}

#[derive(Default)]
struct ParseState {
    has_active_transfer: bool,
    load_paths: Vec<String>,
    unload_paths: Vec<String>,
    log_directories: Vec<String>,
}

fn parse_construct(
    chars: &[char],
    tokens: &[Token],
    target_index: usize,
    is_create: bool,
    state: &mut ParseState,
) {
    if target_index >= tokens.len() {
        return;
    }

    let mut target_path: Option<String> = None;
    let mut cursor = target_index;
    if is_create {
        if tokens[cursor].kind == TokenKind::String {
            target_path = Some(tokens[cursor].value.clone());
            cursor += 1;
            if !skip_optional_column_list(tokens, &mut cursor) {
                return;
            }
        } else {
            if !read_qualified_identifier(tokens, &mut cursor) {
                return;
            }
            if cursor < tokens.len() && tokens[cursor].kind == TokenKind::String {
                // Optional [name] before the literal path (unload form).
                target_path = Some(tokens[cursor].value.clone());
                cursor += 1;
                if !skip_optional_column_list(tokens, &mut cursor) {
                    return;
                }
            } else if cursor < tokens.len() && is_word(&tokens[cursor], "SAMEAS") {
                cursor += 1;
                if !read_qualified_identifier(tokens, &mut cursor) {
                    return;
                }
            } else if !skip_optional_column_list(tokens, &mut cursor) {
                return;
            }
        }
    } else {
        if tokens[cursor].kind == TokenKind::String {
            target_path = Some(tokens[cursor].value.clone());
            cursor += 1;
        } else if read_qualified_identifier(tokens, &mut cursor) {
            if cursor < tokens.len() && tokens[cursor].kind == TokenKind::String {
                // Optional name before the literal path (load form).
                target_path = Some(tokens[cursor].value.clone());
                cursor += 1;
            }
            // A bare name is not a path literal and authorizes no path; it
            // still consumes the EXTERNAL target position.
        } else {
            return;
        }
        if !skip_optional_column_list(tokens, &mut cursor) {
            return;
        }
    }

    if cursor >= tokens.len() || !is_word(&tokens[cursor], "USING") {
        return;
    }
    if cursor + 1 >= tokens.len() || !is_other(&tokens[cursor + 1], "(") {
        return;
    }
    let open_index = cursor + 1;
    let Some(close_index) = find_matching_paren(tokens, open_index) else {
        return;
    };

    let options = parse_options(chars, tokens, open_index + 1, close_index);
    if !options.has_remote_source {
        return;
    }

    state.has_active_transfer = true;
    let paths = if is_create {
        &mut state.unload_paths
    } else {
        &mut state.load_paths
    };
    if let Some(path) = target_path {
        paths.push(path);
    }
    paths.extend(options.data_objects);
    state.log_directories.extend(options.log_directories);
}

pub(crate) fn analyze_external_sql(sql: &str) -> ExternalSqlAnalysis {
    if sql.is_empty() {
        return ExternalSqlAnalysis::none();
    }
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("external") && !lower.contains("remotesource") {
        return ExternalSqlAnalysis::none();
    }

    let Some(tokens) = tokenize(sql) else {
        return ExternalSqlAnalysis::unparseable_analysis();
    };
    let chars: Vec<char> = sql.chars().collect();
    let mut state = ParseState::default();

    for (index, token) in tokens.iter().enumerate() {
        if token.kind != TokenKind::Word || has_qualifier(&tokens, index) {
            continue;
        }
        if is_word(token, "CREATE")
            && index + 2 < tokens.len()
            && is_word(&tokens[index + 1], "EXTERNAL")
            && is_word(&tokens[index + 2], "TABLE")
        {
            parse_construct(&chars, &tokens, index + 3, true, &mut state);
        } else if is_word(token, "FROM")
            && index + 1 < tokens.len()
            && is_word(&tokens[index + 1], "EXTERNAL")
        {
            parse_construct(&chars, &tokens, index + 2, false, &mut state);
        }
    }

    if !state.has_active_transfer {
        return ExternalSqlAnalysis::none();
    }
    ExternalSqlAnalysis {
        allows_transfer: true,
        unparseable: false,
        load_paths: state.load_paths,
        unload_paths: state.unload_paths,
        log_directories: state.log_directories,
    }
}

/// Build the protocol error used when a server-requested transfer is not
/// authorized by the statement. `NzError::Protocol` retires the session.
pub(crate) fn refusal_error(detail: impl AsRef<str>) -> NzError {
    NzError::Protocol(format!(
        "Refusing a server-requested external-table file transfer: {}; \
         the connection is no longer safe to reuse",
        detail.as_ref()
    ))
}

/// Per-statement transfer claims: direction and duplicate protection.
pub(crate) struct ExternalTransferState {
    analysis: ExternalSqlAnalysis,
    used_load_indexes: HashSet<isize>,
    used_unload_indexes: HashSet<isize>,
    used_log_transfers: HashSet<String>,
    log_transfer_count: usize,
}

impl ExternalTransferState {
    pub(crate) fn deny_all() -> Self {
        Self::for_analysis(ExternalSqlAnalysis::none())
    }

    pub(crate) fn begin(sql: &str) -> Self {
        Self::for_analysis(analyze_external_sql(sql))
    }

    fn for_analysis(analysis: ExternalSqlAnalysis) -> Self {
        Self {
            analysis,
            used_load_indexes: HashSet::new(),
            used_unload_indexes: HashSet::new(),
            used_log_transfers: HashSet::new(),
            log_transfer_count: 0,
        }
    }

    pub(crate) fn allows_transfer(&self) -> bool {
        self.analysis.allows_transfer()
    }

    pub(crate) fn has_declared_log_directory(&self) -> bool {
        self.analysis.has_declared_log_directory()
    }

    pub(crate) fn require_load_path(&mut self, server_path: &str) -> NzResult<()> {
        let index = self.analysis.match_load_path_index(server_path);
        if index < 0 {
            return Err(refusal_error(format!(
                "the server named '{server_path}', which the current statement did not name as a load source"
            )));
        }
        if !self.used_load_indexes.insert(index) {
            return Err(refusal_error(format!(
                "the current statement already transferred the load source '{server_path}'"
            )));
        }
        Ok(())
    }

    pub(crate) fn require_unload_path(
        &mut self,
        server_path: &str,
        unload_open: bool,
    ) -> NzResult<()> {
        let index = self.analysis.match_unload_path_index(server_path);
        if index < 0 {
            return Err(refusal_error(format!(
                "the server named '{server_path}', which the current statement did not name as an unload target"
            )));
        }
        if unload_open {
            return Err(refusal_error(
                "an unload target is already open for this statement",
            ));
        }
        if !self.used_unload_indexes.insert(index) {
            return Err(refusal_error(format!(
                "the current statement already unloaded to '{server_path}'"
            )));
        }
        Ok(())
    }

    pub(crate) fn require_log_directory(&self, server_log_directory: &str) -> NzResult<()> {
        if !self.analysis.matches_log_directory(server_log_directory) {
            return Err(refusal_error(format!(
                "the server named log directory '{server_log_directory}', which the current statement did not declare in LOGDIR"
            )));
        }
        Ok(())
    }

    pub(crate) fn claim_log_transfer(&mut self, filename: &str, log_type: i32) -> NzResult<()> {
        if self.log_transfer_count >= 3 {
            return Err(refusal_error(
                "the current statement already received the maximum of 3 log file transfers",
            ));
        }
        let raw_key = format!("{log_type}:{filename}");
        let key = if is_windows_paths() {
            raw_key.to_lowercase()
        } else {
            raw_key
        };
        if !self.used_log_transfers.insert(key) {
            return Err(refusal_error(format!(
                "the server repeated the log file transfer '{filename}' (type {log_type})"
            )));
        }
        self.log_transfer_count += 1;
        Ok(())
    }
}

type NzResult<T> = crate::NzResult<T>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinary_and_incomplete_statements_do_not_allow_transfers() {
        for sql in [
            "",
            "SELECT 1",
            "SELECT version()",
            "SELECT * FROM JUST_DATA.ADMIN.DIMDATE",
            "SELECT * FROM EXTERNAL 'C:\\data\\file.csv'",
            "SELECT * FROM T USING (REMOTESOURCE 'jdbc')",
            "CREATE EXTERNAL TABLE 'C:\\data\\out.dat' AS SELECT 1",
        ] {
            let analysis = analyze_external_sql(sql);
            assert!(!analysis.allows_transfer(), "{sql}");
            assert!(!analysis.matches_path("x"), "{sql}");
        }
    }

    #[test]
    fn load_and_unload_statements_bind_paths_to_direction_and_match_logdir() {
        let load = analyze_external_sql(
            "INSERT INTO TARGET SELECT * FROM EXTERNAL 'C:\\data\\source.csv' \
             USING (REMOTESOURCE 'jdbc' DELIMITER '|' LOGDIR 'C:\\data\\logs')",
        );
        assert!(load.allows_transfer());
        assert!(load.matches_load_path("C:\\data\\source.csv"));
        assert!(!load.matches_unload_path("C:\\data\\source.csv"));
        assert!(!load.matches_path("C:\\data\\other.csv"));
        assert!(load.matches_log_directory("C:\\data\\logs"));
        assert!(!load.matches_log_directory("C:\\data\\other"));

        let unload = analyze_external_sql(
            "CREATE EXTERNAL TABLE 'C:\\data\\target.dat' \
             USING (REMOTESOURCE 'jdbc' LOGDIR 'C:\\data\\logs') AS SELECT 1",
        );
        assert!(unload.allows_transfer());
        assert!(unload.matches_unload_path("C:\\data\\target.dat"));
        assert!(!unload.matches_load_path("C:\\data\\target.dat"));
        assert!(unload.matches_log_directory("C:\\data\\logs"));

        let undeclared = analyze_external_sql(
            "CREATE EXTERNAL TABLE 'C:\\data\\target.dat' \
             USING (REMOTESOURCE 'jdbc') AS SELECT 1",
        );
        assert!(undeclared.allows_transfer());
        assert!(!undeclared.matches_log_directory("C:\\anything"));
    }

    #[test]
    fn dataobject_inside_using_inherits_direction_but_outside_does_not() {
        let load = analyze_external_sql(
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' \
             USING (REMOTESOURCE 'jdbc' DATAOBJECT('C:\\data\\b.csv'))",
        );
        assert!(load.matches_load_path("C:\\data\\b.csv"));
        assert!(!load.matches_unload_path("C:\\data\\b.csv"));

        let unload = analyze_external_sql(
            "CREATE EXTERNAL TABLE T USING (REMOTESOURCE 'jdbc' \
             DATAOBJECT('C:\\data\\b.csv')) AS SELECT 1",
        );
        assert!(unload.matches_unload_path("C:\\data\\b.csv"));
        assert!(!unload.matches_load_path("C:\\data\\b.csv"));

        let trailing = analyze_external_sql(
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' USING (REMOTESOURCE 'jdbc') \
             DATAOBJECT('C:\\data\\secret.dat')",
        );
        assert!(trailing.matches_load_path("C:\\data\\a.csv"));
        assert!(!trailing.matches_path("C:\\data\\secret.dat"));

        let in_select = analyze_external_sql(
            "SELECT dataobject('C:\\data\\secret.dat') FROM EXTERNAL 'C:\\data\\a.csv' \
             USING (REMOTESOURCE 'jdbc')",
        );
        assert!(!in_select.matches_path("C:\\data\\secret.dat"));
    }

    #[test]
    fn false_positives_in_where_comments_and_literals_do_not_authorize_paths() {
        for sql in [
            "SELECT * FROM T WHERE external = 'C:\\data\\a.csv' AND remotesource = 1",
            "SELECT dataobject('C:\\data\\secret.dat') FROM T WHERE external = 'x' AND remotesource = 'y'",
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' WHERE remotesource = 'jdbc'",
            "SELECT 'REMOTESOURCE' FROM EXTERNAL 'C:\\data\\a.csv'",
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' -- REMOTESOURCE 'jdbc'",
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' /* REMOTESOURCE 'jdbc' */",
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' USING (\"REMOTESOURCE\" 'jdbc')",
            "SELECT $$REMOTESOURCE$$ FROM EXTERNAL 'C:\\data\\a.csv'",
            "SELECT 1 /* outer /* inner */ FROM EXTERNAL 'C:\\data\\a.csv' USING (REMOTESOURCE 'jdbc') */",
        ] {
            let analysis = analyze_external_sql(sql);
            assert!(!analysis.allows_transfer(), "{sql}");
            assert!(!analysis.matches_path("C:\\data\\a.csv"), "{sql}");
            assert!(!analysis.matches_path("C:\\data\\secret.dat"), "{sql}");
        }
    }

    #[test]
    fn unterminated_constructs_fail_closed() {
        for sql in [
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' USING (REMOTESOURCE 'jdbc') /* unterminated",
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' USING (REMOTESOURCE 'jdbc') 'unterminated",
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' USING (REMOTESOURCE 'jdbc') \"unterminated",
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' USING (REMOTESOURCE 'jdbc') $tag$unterminated",
        ] {
            let analysis = analyze_external_sql(sql);
            assert!(analysis.unparseable, "{sql}");
            assert!(!analysis.allows_transfer(), "{sql}");
            assert!(!analysis.matches_path("C:\\data\\a.csv"), "{sql}");
        }
    }

    #[test]
    fn nested_comments_and_bare_external_targets_are_handled() {
        let between = analyze_external_sql(
            "SELECT * FROM /* outer /* inner */ still outer */ EXTERNAL 'C:\\data\\a.csv' \
             USING (REMOTESOURCE 'jdbc')",
        );
        assert!(between.allows_transfer());
        assert!(between.matches_load_path("C:\\data\\a.csv"));

        let bare =
            analyze_external_sql("SELECT * FROM EXTERNAL source USING (REMOTESOURCE 'jdbc')");
        assert!(bare.allows_transfer());
        assert!(!bare.matches_path("source"));

        let dollar = analyze_external_sql(
            "SELECT * FROM EXTERNAL $tag$C:\\data\\dollar.csv$tag$ USING (REMOTESOURCE 'jdbc')",
        );
        assert!(dollar.allows_transfer());
        assert!(dollar.matches_load_path("C:\\data\\dollar.csv"));
    }

    #[test]
    fn create_table_as_select_from_external_authorizes_load_and_logdir() {
        let analysis = analyze_external_sql(
            "CREATE TABLE DST AS SELECT * FROM EXTERNAL 'C:\\data\\source.csv' \
             (ID INT, VAL VARCHAR(20)) \
             USING (REMOTESOURCE 'jdbc' DELIMITER '|' LOGDIR 'C:\\data\\logs' MAXERRORS 10)",
        );
        assert!(analysis.allows_transfer());
        assert!(analysis.matches_load_path("C:\\data\\source.csv"));
        assert!(analysis.matches_log_directory("C:\\data\\logs"));
        assert!(!analysis.matches_log_directory("C:\\data\\other"));
    }

    #[test]
    fn identifier_same_as_and_named_forms_are_supported() {
        for (sql, path) in [
            (
                "CREATE EXTERNAL TABLE demo_ext SAMEAS emp \
                 USING (REMOTESOURCE 'jdbc' DATAOBJECT('/tmp/demo.out') DELIMITER '|')",
                "/tmp/demo.out",
            ),
            (
                "CREATE EXTERNAL TABLE schema.demo_ext (ID INT, VAL VARCHAR(20)) \
                 USING (REMOTESOURCE 'jdbc' DATAOBJECT('/tmp/demo.out'))",
                "/tmp/demo.out",
            ),
            (
                "CREATE EXTERNAL TABLE \"S\".\"T\" SAMEAS \"EMP\" \
                 USING (DATAOBJECT('/tmp/demo.out') REMOTESOURCE 'jdbc')",
                "/tmp/demo.out",
            ),
            (
                "CREATE EXTERNAL TABLE export_name '/tmp/demo.out' \
                 USING (REMOTESOURCE 'jdbc') AS SELECT 1",
                "/tmp/demo.out",
            ),
            (
                "CREATE EXTERNAL TABLE db.schema.demo_ext (ID INT) \
                 USING (DATAOBJECT('/tmp/demo.out') REMOTESOURCE 'jdbc')",
                "/tmp/demo.out",
            ),
        ] {
            let analysis = analyze_external_sql(sql);
            assert!(analysis.allows_transfer(), "{sql}");
            assert!(analysis.matches_unload_path(path), "{sql}");
            assert!(!analysis.matches_load_path(path), "{sql}");
        }

        let named_load = analyze_external_sql(
            "SELECT * FROM EXTERNAL src_name '/tmp/in.csv' \
             USING (REMOTESOURCE 'jdbc' LOGDIR '/tmp/logs')",
        );
        assert!(named_load.allows_transfer());
        assert!(named_load.matches_load_path("/tmp/in.csv"));
        assert!(!named_load.matches_unload_path("/tmp/in.csv"));
        assert!(named_load.matches_log_directory("/tmp/logs"));
    }

    #[test]
    fn malformed_create_preamble_does_not_authorize_paths() {
        for sql in [
            "CREATE EXTERNAL TABLE t AS SELECT a FROM x JOIN y \
             USING (REMOTESOURCE 'jdbc' DATAOBJECT('C:\\data\\secret.dat'))",
            "CREATE EXTERNAL TABLE t extra \
             USING (REMOTESOURCE 'jdbc' DATAOBJECT('C:\\data\\secret.dat'))",
            "CREATE EXTERNAL TABLE t SAMEAS \
             USING (REMOTESOURCE 'jdbc' DATAOBJECT('C:\\data\\secret.dat'))",
            "CREATE EXTERNAL TABLE t SAMEAS emp extra \
             USING (REMOTESOURCE 'jdbc' DATAOBJECT('C:\\data\\secret.dat'))",
            "CREATE EXTERNAL TABLE t.x. \
             USING (REMOTESOURCE 'jdbc' DATAOBJECT('C:\\data\\secret.dat'))",
        ] {
            let analysis = analyze_external_sql(sql);
            assert!(!analysis.allows_transfer(), "{sql}");
            assert!(!analysis.matches_path("C:\\data\\secret.dat"), "{sql}");
        }
    }

    #[test]
    fn logdir_forms_and_declaration_state_are_tracked() {
        let bare = analyze_external_sql(
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' \
             USING (REMOTESOURCE 'jdbc' LOGDIR C:\\logs\\nz)",
        );
        assert!(bare.has_declared_log_directory());
        assert!(bare.matches_log_directory("C:\\logs\\nz"));
        assert!(!bare.matches_log_directory("C:\\logs\\other"));

        let equals = analyze_external_sql(
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' \
             USING (REMOTESOURCE 'jdbc' LOGDIR = '/var/log/nz')",
        );
        assert!(equals.matches_log_directory("/var/log/nz"));
        assert!(!equals.matches_log_directory("/var/log/other"));

        let undeclared = analyze_external_sql(
            "SELECT * FROM EXTERNAL 'C:\\data\\a.csv' USING (REMOTESOURCE 'jdbc')",
        );
        assert!(undeclared.allows_transfer());
        assert!(!undeclared.has_declared_log_directory());
        assert!(!undeclared.matches_log_directory("C:\\logs\\nz"));

        let none = analyze_external_sql("SELECT 1");
        assert!(!none.allows_transfer());
        assert!(!none.has_declared_log_directory());
    }

    #[test]
    fn mixed_constructs_bind_directions_and_share_logdir() {
        let analysis = analyze_external_sql(
            "CREATE EXTERNAL TABLE 'C:\\data\\out.dat' \
             USING (REMOTESOURCE 'jdbc' LOGDIR 'C:\\data\\logs') AS \
             SELECT * FROM EXTERNAL 'C:\\data\\in.csv' USING (REMOTESOURCE 'jdbc')",
        );
        assert!(analysis.allows_transfer());
        assert!(analysis.matches_load_path("C:\\data\\in.csv"));
        assert!(!analysis.matches_unload_path("C:\\data\\in.csv"));
        assert!(analysis.matches_unload_path("C:\\data\\out.dat"));
        assert!(!analysis.matches_load_path("C:\\data\\out.dat"));
        assert!(analysis.matches_log_directory("C:\\data\\logs"));
    }

    #[test]
    fn escaped_quotes_and_path_normalization_match() {
        let escaped = analyze_external_sql(
            "SELECT * FROM EXTERNAL 'C:\\data\\it''s.csv' USING (REMOTESOURCE 'jdbc')",
        );
        assert!(escaped.matches_path("C:\\data\\it's.csv"));
        assert!(!escaped.matches_path("C:\\data\\its.csv"));

        let declared = std::path::Path::new("nested").join("..").join("file.dat");
        let normalized = std::path::absolute("file.dat").unwrap();
        let sql = format!(
            "SELECT * FROM EXTERNAL '{}' USING (REMOTESOURCE 'jdbc')",
            declared.to_string_lossy().replace('\'', "''")
        );
        let analysis = analyze_external_sql(&sql);
        assert!(analysis.matches_path(&declared.to_string_lossy()));
        assert!(analysis.matches_path(&normalized.to_string_lossy()));
        assert!(
            !analysis.matches_path(&std::path::absolute("other.dat").unwrap().to_string_lossy())
        );
    }

    #[test]
    fn claims_refuse_duplicates_and_limit_logs_to_three() {
        let mut state = ExternalTransferState::begin(
            "INSERT INTO TARGET SELECT * FROM EXTERNAL 'C:\\data\\source.csv' \
             USING (REMOTESOURCE 'jdbc' LOGDIR 'C:\\data\\logs')",
        );
        assert!(state.require_load_path("C:\\data\\source.csv").is_ok());
        assert!(state.require_load_path("C:\\data\\source.csv").is_err());
        assert!(state
            .require_unload_path("C:\\data\\source.csv", false)
            .is_err());

        let mut logs = ExternalTransferState::begin(
            "CREATE EXTERNAL TABLE 'C:\\data\\out.dat' \
             USING (REMOTESOURCE 'jdbc' LOGDIR 'C:\\data\\logs') AS SELECT 1",
        );
        assert!(logs.require_log_directory("C:\\data\\logs").is_ok());
        assert!(logs.require_log_directory("C:\\data\\other").is_err());
        assert!(logs.claim_log_transfer("job", 1).is_ok());
        assert!(logs.claim_log_transfer("job", 1).is_err());
        assert!(logs.claim_log_transfer("two", 2).is_ok());
        assert!(logs.claim_log_transfer("three", 3).is_ok());
        assert!(logs.claim_log_transfer("four", 1).is_err());
    }
}
