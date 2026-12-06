use std::collections::HashMap;
use std::sync::Arc;

use liquid::model::{Object, Value};
use thiserror::Error;

use crate::domain::{Attempt, Issue};

/// Maximum supported prompt template byte length (128 KiB).
pub const MAX_PROMPT_TEMPLATE_BYTES: usize = 128 * 1024;

#[derive(Debug, Error)]
pub enum PromptError {
    #[error("prompt template exceeds maximum size of {max_bytes} bytes (got {actual_bytes} bytes)")]
    TemplateTooLarge {
        max_bytes: usize,
        actual_bytes: usize,
    },

    #[error("prompt template body is empty")]
    EmptyTemplate,

    #[error("malformed Liquid tag: {detail}")]
    MalformedTag { detail: String },

    #[error("unsupported Liquid tag `{tag}` in Phase 1 strict template")]
    UnsupportedTag { tag: String },

    #[error("unknown template variable or field `{name}`")]
    UnknownVariable { name: String },

    #[error("Liquid parse error (syntax or unknown filter): {0}")]
    LiquidParse(String),

    #[error("Liquid render error: {0}")]
    LiquidRender(String),
}

/// Strictly validated and compiled Liquid prompt template.
#[derive(Clone)]
pub struct PromptTemplate {
    source: String,
    compiled: Arc<liquid::Template>,
}

impl std::fmt::Debug for PromptTemplate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PromptTemplate")
            .field("source_len", &self.source.len())
            .finish()
    }
}

impl PromptTemplate {
    /// Parses and strictly validates a Liquid template.
    ///
    /// Validation runs both a static scoped-local AST lint (so unknown variables in
    /// unexecuted conditional branches are always rejected) and the real `liquid` parser
    /// (so syntax errors and unknown filters are rejected).
    pub fn parse(source: &str) -> Result<Self, PromptError> {
        if source.len() > MAX_PROMPT_TEMPLATE_BYTES {
            return Err(PromptError::TemplateTooLarge {
                max_bytes: MAX_PROMPT_TEMPLATE_BYTES,
                actual_bytes: source.len(),
            });
        }
        if source.trim().is_empty() {
            return Err(PromptError::EmptyTemplate);
        }

        validate_template_strict(source)?;

        let parser = liquid::ParserBuilder::with_stdlib()
            .build()
            .map_err(|err| PromptError::LiquidParse(err.to_string()))?;
        let compiled = parser
            .parse(source)
            .map_err(|err| PromptError::LiquidParse(err.to_string()))?;

        Ok(Self {
            source: source.to_owned(),
            compiled: Arc::new(compiled),
        })
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    /// Renders the template with domain `issue` and `attempt` (`First` -> `null`, `Retry(n)` -> `n`).
    pub fn render(&self, issue: &Issue, attempt: Attempt) -> Result<String, PromptError> {
        self.render_with_dependencies(issue, attempt, &[])
    }

    /// Renders the template with the direct-dependency handoff summaries exposed as
    /// `dependencies` (each item has `id`, `identifier`, `title`, and `handoff`).
    pub fn render_with_dependencies(
        &self,
        issue: &Issue,
        attempt: Attempt,
        dependencies: &[PromptDependency],
    ) -> Result<String, PromptError> {
        let globals = build_liquid_globals(issue, attempt, dependencies);
        self.compiled
            .render(&globals)
            .map_err(|err| PromptError::LiquidRender(err.to_string()))
    }
}

/// One direct dependency exposed to the prompt template as an item of `dependencies`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptDependency {
    pub id: String,
    pub identifier: String,
    pub title: String,
    pub handoff: Option<String>,
}

fn build_liquid_globals(
    issue: &Issue,
    attempt: Attempt,
    dependencies: &[PromptDependency],
) -> Object {
    let mut issue_obj = Object::new();
    issue_obj.insert("id".into(), Value::scalar(issue.id.clone()));
    issue_obj.insert("identifier".into(), Value::scalar(issue.identifier.clone()));
    issue_obj.insert("title".into(), Value::scalar(issue.title.clone()));
    issue_obj.insert(
        "description".into(),
        match &issue.description {
            Some(desc) => Value::scalar(desc.clone()),
            None => Value::Nil,
        },
    );
    issue_obj.insert("state".into(), Value::scalar(issue.state.clone()));
    issue_obj.insert(
        "priority".into(),
        match issue.priority {
            Some(p) => Value::scalar(i64::from(p)),
            None => Value::Nil,
        },
    );
    issue_obj.insert(
        "labels".into(),
        Value::Array(
            issue
                .labels
                .iter()
                .cloned()
                .map(Value::scalar)
                .collect::<Vec<_>>(),
        ),
    );
    issue_obj.insert(
        "blockers".into(),
        Value::Array(
            issue
                .blockers
                .iter()
                .map(|blocker| {
                    let mut b = Object::new();
                    b.insert("id".into(), Value::scalar(blocker.id.clone()));
                    b.insert(
                        "identifier".into(),
                        Value::scalar(blocker.identifier.clone()),
                    );
                    b.insert("state".into(), Value::scalar(blocker.state.clone()));
                    b.insert(
                        "title".into(),
                        match &blocker.title {
                            Some(t) => Value::scalar(t.clone()),
                            None => Value::Nil,
                        },
                    );
                    Value::Object(b)
                })
                .collect::<Vec<_>>(),
        ),
    );
    issue_obj.insert(
        "created_at".into(),
        match &issue.created_at {
            Some(ts) => Value::scalar(ts.clone()),
            None => Value::Nil,
        },
    );
    issue_obj.insert(
        "updated_at".into(),
        match &issue.updated_at {
            Some(ts) => Value::scalar(ts.clone()),
            None => Value::Nil,
        },
    );

    let mut globals = Object::new();
    globals.insert("issue".into(), Value::Object(issue_obj));
    globals.insert(
        "attempt".into(),
        match attempt {
            Attempt::First => Value::Nil,
            Attempt::Retry(n) => Value::scalar(i64::from(n.get())),
        },
    );
    globals.insert(
        "dependencies".into(),
        Value::Array(
            dependencies
                .iter()
                .map(|dependency| {
                    let mut item = Object::new();
                    item.insert("id".into(), Value::scalar(dependency.id.clone()));
                    item.insert(
                        "identifier".into(),
                        Value::scalar(dependency.identifier.clone()),
                    );
                    item.insert("title".into(), Value::scalar(dependency.title.clone()));
                    item.insert(
                        "handoff".into(),
                        match &dependency.handoff {
                            Some(handoff) => Value::scalar(handoff.clone()),
                            None => Value::Nil,
                        },
                    );
                    Value::Object(item)
                })
                .collect::<Vec<_>>(),
        ),
    );
    globals
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VarType {
    Issue,
    Blocker,
    BlockerList,
    StringList,
    OptionalNumber,
    Forloop,
    Dependency,
    DependencyList,
    Scalar,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockKind {
    If,
    Unless,
    For,
    ForElse,
}

#[derive(Debug)]
enum Token<'a> {
    Output(&'a str),
    Tag(&'a str),
}

fn validate_template_strict(source: &str) -> Result<(), PromptError> {
    let tokens = tokenize_liquid(source)?;

    let mut scopes: Vec<HashMap<String, VarType>> = vec![HashMap::from([
        ("issue".to_owned(), VarType::Issue),
        ("attempt".to_owned(), VarType::OptionalNumber),
        ("dependencies".to_owned(), VarType::DependencyList),
    ])];
    let mut blocks: Vec<BlockKind> = Vec::new();
    let mut in_comment = false;
    let mut in_raw = false;

    for token in tokens {
        match token {
            Token::Output(expr) => {
                if in_comment || in_raw {
                    continue;
                }
                let expr = expr.trim();
                if expr.is_empty() {
                    return Err(PromptError::MalformedTag {
                        detail: "empty output expression `{{ }}`".to_owned(),
                    });
                }
                validate_filtered_expression(expr, &scopes)?;
            }
            Token::Tag(raw_tag) => {
                let tag_body = raw_tag.trim();
                if tag_body.is_empty() {
                    return Err(PromptError::MalformedTag {
                        detail: "empty tag `{% %}`".to_owned(),
                    });
                }

                let (keyword, rest) = split_first_word(tag_body);
                if in_comment {
                    if keyword == "endcomment" {
                        in_comment = false;
                    }
                    continue;
                }
                if in_raw {
                    if keyword == "endraw" {
                        in_raw = false;
                    }
                    continue;
                }

                match keyword {
                    "comment" => {
                        in_comment = true;
                    }
                    "raw" => {
                        in_raw = true;
                    }
                    "if" => {
                        validate_condition(rest, &scopes)?;
                        blocks.push(BlockKind::If);
                    }
                    "elsif" => {
                        if blocks.last() != Some(&BlockKind::If) {
                            return Err(PromptError::MalformedTag {
                                detail: "`elsif` outside of `if` block".to_owned(),
                            });
                        }
                        validate_condition(rest, &scopes)?;
                    }
                    "else" => {
                        if !matches!(
                            blocks.last(),
                            Some(BlockKind::If | BlockKind::Unless | BlockKind::For)
                        ) {
                            return Err(PromptError::MalformedTag {
                                detail: "`else` outside of conditional or `for` block".to_owned(),
                            });
                        }
                        if matches!(blocks.last(), Some(BlockKind::For)) {
                            scopes.pop();
                            *blocks.last_mut().expect("for block is open") = BlockKind::ForElse;
                        }
                        if !rest.trim().is_empty() {
                            return Err(PromptError::MalformedTag {
                                detail: format!("unexpected tokens after `else`: `{rest}`"),
                            });
                        }
                    }
                    "endif" => {
                        if blocks.pop() != Some(BlockKind::If) {
                            return Err(PromptError::MalformedTag {
                                detail: "mismatched `endif`".to_owned(),
                            });
                        }
                    }
                    "unless" => {
                        validate_condition(rest, &scopes)?;
                        blocks.push(BlockKind::Unless);
                    }
                    "endunless" => {
                        if blocks.pop() != Some(BlockKind::Unless) {
                            return Err(PromptError::MalformedTag {
                                detail: "mismatched `endunless`".to_owned(),
                            });
                        }
                    }
                    "for" => {
                        let (loop_var, elem_type) = validate_for_tag(rest, &scopes)?;
                        let mut loop_scope = HashMap::new();
                        loop_scope.insert(loop_var, elem_type);
                        loop_scope.insert("forloop".to_owned(), VarType::Forloop);
                        scopes.push(loop_scope);
                        blocks.push(BlockKind::For);
                    }
                    "endfor" => match blocks.pop() {
                        Some(BlockKind::For) => {
                            scopes.pop();
                        }
                        Some(BlockKind::ForElse) => {}
                        _ => {
                            return Err(PromptError::MalformedTag {
                                detail: "mismatched `endfor`".to_owned(),
                            });
                        }
                    },
                    other => {
                        return Err(PromptError::UnsupportedTag {
                            tag: other.to_owned(),
                        });
                    }
                }
            }
        }
    }

    if in_comment {
        return Err(PromptError::MalformedTag {
            detail: "unclosed `comment` block".to_owned(),
        });
    }
    if in_raw {
        return Err(PromptError::MalformedTag {
            detail: "unclosed `raw` block".to_owned(),
        });
    }
    if let Some(unclosed) = blocks.last() {
        return Err(PromptError::MalformedTag {
            detail: format!("unclosed `{unclosed:?}` block"),
        });
    }

    Ok(())
}

fn tokenize_liquid(source: &str) -> Result<Vec<Token<'_>>, PromptError> {
    let bytes = source.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;

    while i + 1 < bytes.len() {
        if bytes[i] == b'{' && bytes[i + 1] == b'{' {
            let mut start = i + 2;
            if start < bytes.len() && bytes[start] == b'-' {
                start += 1;
            }
            let end = find_closing_delim(source, start, "}}").ok_or_else(|| {
                PromptError::MalformedTag {
                    detail: "unclosed `{{` output tag".to_owned(),
                }
            })?;
            let mut inner_end = end;
            if inner_end > start && bytes[inner_end - 1] == b'-' {
                inner_end -= 1;
            }
            tokens.push(Token::Output(&source[start..inner_end]));
            i = end + 2;
        } else if bytes[i] == b'{' && bytes[i + 1] == b'%' {
            let mut start = i + 2;
            if start < bytes.len() && bytes[start] == b'-' {
                start += 1;
            }
            let end = find_closing_delim(source, start, "%}").ok_or_else(|| {
                PromptError::MalformedTag {
                    detail: "unclosed `{%` control tag".to_owned(),
                }
            })?;
            let mut inner_end = end;
            if inner_end > start && bytes[inner_end - 1] == b'-' {
                inner_end -= 1;
            }
            tokens.push(Token::Tag(&source[start..inner_end]));
            i = end + 2;
        } else {
            i += 1;
        }
    }

    Ok(tokens)
}

fn find_closing_delim(source: &str, start: usize, delim: &str) -> Option<usize> {
    let tail = &source[start..];
    unquoted(tail)
        .find(|&(index, _)| tail[index..].starts_with(delim))
        .map(|(index, _)| start + index)
}

fn split_first_word(input: &str) -> (&str, &str) {
    let trimmed = input.trim();
    match trimmed.find(char::is_whitespace) {
        Some(idx) => (&trimmed[..idx], trimmed[idx..].trim()),
        None => (trimmed, ""),
    }
}

fn validate_for_tag(
    rest: &str,
    scopes: &[HashMap<String, VarType>],
) -> Result<(String, VarType), PromptError> {
    let (var_name, after_var) = split_first_word(rest);
    if !is_valid_ident(var_name) {
        return Err(PromptError::MalformedTag {
            detail: format!("invalid `for` loop variable `{var_name}`"),
        });
    }
    let (in_kw, after_in) = split_first_word(after_var);
    if in_kw != "in" {
        return Err(PromptError::MalformedTag {
            detail: format!("expected `in` in `for` tag, found `{in_kw}`"),
        });
    }

    let (collection_expr, modifiers) = split_first_word(after_in);
    if collection_expr.is_empty() {
        return Err(PromptError::MalformedTag {
            detail: "missing collection expression in `for` tag".to_owned(),
        });
    }

    let collection_type = validate_value_or_literal(collection_expr, scopes)?;
    let elem_type = match collection_type {
        VarType::BlockerList => VarType::Blocker,
        VarType::DependencyList => VarType::Dependency,
        VarType::StringList => VarType::Scalar,
        _ => VarType::Scalar,
    };

    // Validate optional `limit: <expr>` / `offset: <expr>` / `reversed` modifiers.
    if !modifiers.trim().is_empty() {
        let mut cursor = modifiers.trim();
        while !cursor.is_empty() {
            let (tok, next) = split_first_word(cursor);
            match tok {
                "reversed" => {
                    cursor = next;
                }
                "limit:" | "offset:" => {
                    let (val, after_val) = split_first_word(next);
                    if val.is_empty() {
                        return Err(PromptError::MalformedTag {
                            detail: format!("missing value for `for` modifier `{tok}`"),
                        });
                    }
                    validate_value_or_literal(val, scopes)?;
                    cursor = after_val;
                }
                other if other.starts_with("limit:") || other.starts_with("offset:") => {
                    let (_, val) = other.split_once(':').unwrap_or(("", ""));
                    if val.is_empty() {
                        return Err(PromptError::MalformedTag {
                            detail: format!("missing value for `for` modifier `{other}`"),
                        });
                    }
                    validate_value_or_literal(val, scopes)?;
                    cursor = next;
                }
                other => {
                    return Err(PromptError::MalformedTag {
                        detail: format!("unsupported `for` modifier `{other}`"),
                    });
                }
            }
        }
    }

    Ok((var_name.to_owned(), elem_type))
}

fn validate_filtered_expression(
    expr: &str,
    scopes: &[HashMap<String, VarType>],
) -> Result<VarType, PromptError> {
    let segments = split_outside_quotes(expr, b'|');
    let Some(base_expr) = segments.first() else {
        return Err(PromptError::MalformedTag {
            detail: "empty expression".to_owned(),
        });
    };

    let base_type = validate_value_or_literal(base_expr.trim(), scopes)?;

    for filter_segment in segments.iter().skip(1) {
        let filter_segment = filter_segment.trim();
        if filter_segment.is_empty() {
            return Err(PromptError::MalformedTag {
                detail: "empty filter in pipeline".to_owned(),
            });
        }
        if let Some((_filter_name, args_str)) = filter_segment.split_once(':') {
            for arg in split_outside_quotes(args_str, b',') {
                let arg = arg.trim();
                if arg.is_empty() {
                    continue;
                }
                // Support named filter arguments `key: value` as well as positional args.
                let value_part = match split_once_outside_quotes(arg, b':') {
                    Some((_k, v)) => v.trim(),
                    None => arg,
                };
                validate_value_or_literal(value_part, scopes)?;
            }
        }
    }

    if segments.len() > 1 {
        Ok(VarType::Scalar)
    } else {
        Ok(base_type)
    }
}

fn validate_condition(
    condition: &str,
    scopes: &[HashMap<String, VarType>],
) -> Result<(), PromptError> {
    let condition = condition.trim();
    if condition.is_empty() {
        return Err(PromptError::MalformedTag {
            detail: "empty condition expression".to_owned(),
        });
    }

    for clause in split_logical_clauses(condition) {
        let clause = clause.trim();
        if clause.is_empty() {
            return Err(PromptError::MalformedTag {
                detail: format!("malformed condition `{condition}`"),
            });
        }

        if let Some((lhs, rhs)) = split_comparison(clause) {
            validate_value_or_literal(lhs.trim(), scopes)?;
            validate_value_or_literal(rhs.trim(), scopes)?;
        } else {
            validate_value_or_literal(clause, scopes)?;
        }
    }

    Ok(())
}

fn split_logical_clauses(input: &str) -> Vec<&str> {
    let mut clauses = Vec::new();
    let mut start = 0;
    for (index, character) in unquoted(input) {
        if !character.is_whitespace()
            || index < start
            || input[..index].ends_with(char::is_whitespace)
        {
            continue;
        }
        let tail = input[index..].trim_start();
        let operator = ["and", "or"].into_iter().find_map(|word| {
            tail.strip_prefix(word)
                .filter(|rest| rest.starts_with(char::is_whitespace))
        });
        if let Some(rest) = operator {
            clauses.push(&input[start..index]);
            start = input.len() - rest.len();
        }
    }
    clauses.push(&input[start..]);
    clauses
}

fn split_comparison(clause: &str) -> Option<(&str, &str)> {
    const OPS: &[&str] = &["==", "!=", "<=", ">=", "<", ">", " contains "];
    unquoted(clause).find_map(|(index, _)| {
        OPS.iter().find_map(|op| {
            clause[index..]
                .strip_prefix(op)
                .map(|rhs| (&clause[..index], rhs))
        })
    })
}

fn split_outside_quotes(input: &str, sep: u8) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    for (index, character) in unquoted(input) {
        if character == char::from(sep) {
            parts.push(&input[start..index]);
            start = index + 1;
        }
    }
    parts.push(&input[start..]);
    parts
}

fn split_once_outside_quotes(input: &str, sep: u8) -> Option<(&str, &str)> {
    unquoted(input)
        .find(|&(_, character)| character == char::from(sep))
        .map(|(index, _)| (&input[..index], &input[index + 1..]))
}

fn unquoted(input: &str) -> impl Iterator<Item = (usize, char)> + '_ {
    let mut quote = None;
    let mut escaped = false;
    input.char_indices().filter(move |&(_, character)| {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == delimiter {
                quote = None;
            }
            false
        } else if matches!(character, '"' | '\'') {
            quote = Some(character);
            false
        } else {
            true
        }
    })
}

fn validate_value_or_literal(
    token: &str,
    scopes: &[HashMap<String, VarType>],
) -> Result<VarType, PromptError> {
    let token = token.trim();
    if token.is_empty() {
        return Err(PromptError::MalformedTag {
            detail: "empty operand".to_owned(),
        });
    }

    if is_literal(token) {
        return Ok(VarType::Scalar);
    }

    let mut parts = token.split('.');
    let root = parts.next().unwrap_or("");
    if !is_valid_ident(root) {
        return Err(PromptError::UnknownVariable {
            name: token.to_owned(),
        });
    }

    let mut current_type =
        lookup_scope(root, scopes).ok_or_else(|| PromptError::UnknownVariable {
            name: token.to_owned(),
        })?;

    for field in parts {
        if !is_valid_ident(field) {
            return Err(PromptError::UnknownVariable {
                name: token.to_owned(),
            });
        }
        current_type =
            resolve_field(current_type, field).ok_or_else(|| PromptError::UnknownVariable {
                name: token.to_owned(),
            })?;
    }

    Ok(current_type)
}

fn lookup_scope(name: &str, scopes: &[HashMap<String, VarType>]) -> Option<VarType> {
    for scope in scopes.iter().rev() {
        if let Some(ty) = scope.get(name) {
            return Some(*ty);
        }
    }
    None
}

fn resolve_field(parent: VarType, field: &str) -> Option<VarType> {
    match parent {
        VarType::Issue => match field {
            "id" | "identifier" | "title" | "description" | "state" | "priority" | "created_at"
            | "updated_at" => Some(VarType::Scalar),
            "labels" => Some(VarType::StringList),
            "blockers" => Some(VarType::BlockerList),
            _ => None,
        },
        VarType::Blocker => match field {
            "id" | "identifier" | "state" | "title" => Some(VarType::Scalar),
            _ => None,
        },
        VarType::BlockerList => match field {
            "size" => Some(VarType::Scalar),
            "first" | "last" => Some(VarType::Blocker),
            _ => None,
        },
        VarType::StringList => match field {
            "size" | "first" | "last" => Some(VarType::Scalar),
            _ => None,
        },
        VarType::Dependency => match field {
            "id" | "identifier" | "title" | "handoff" => Some(VarType::Scalar),
            _ => None,
        },
        VarType::DependencyList => match field {
            "size" => Some(VarType::Scalar),
            "first" | "last" => Some(VarType::Dependency),
            _ => None,
        },
        VarType::Forloop => match field {
            "index" | "index0" | "rindex" | "rindex0" | "first" | "last" | "length" => {
                Some(VarType::Scalar)
            }
            _ => None,
        },
        VarType::OptionalNumber | VarType::Scalar => None,
    }
}

fn is_literal(token: &str) -> bool {
    if (token.starts_with('\'') && token.ends_with('\'') && token.len() >= 2)
        || (token.starts_with('"') && token.ends_with('"') && token.len() >= 2)
    {
        return true;
    }
    if matches!(token, "true" | "false" | "nil" | "null" | "empty" | "blank") {
        return true;
    }
    token.parse::<i64>().is_ok() || token.parse::<f64>().is_ok()
}

fn is_valid_ident(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}
