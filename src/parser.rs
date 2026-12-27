use crate::types::{
    AggregateStrategy, DataValue, ExportFormat, FilterExpr, Op, PipelineStage, Query,
    combine_filter_exprs,
};
use nom::{
    IResult,
    branch::alt,
    bytes::complete::{tag, take_while, take_while1},
    character::complete::{char, digit1, multispace0, one_of},
    combinator::{map, opt, value},
    multi::{separated_list0, separated_list1},
    sequence::{delimited, preceded, tuple},
};
use ordered_float::OrderedFloat;
use std::cell::Cell;

/// Maximum recursion depth accepted by the query parser. Both nested syntax
/// constructs and recursive `explain(...)` queries share this single budget.
pub const MAX_QUERY_NESTING_DEPTH: usize = 64;

thread_local! {
    static PARSE_DEPTH: Cell<usize> = const { Cell::new(0) };
}

struct ParseDepthGuard;

impl Drop for ParseDepthGuard {
    fn drop(&mut self) {
        PARSE_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

fn enter_parse_depth(input: &str) -> Result<ParseDepthGuard, nom::Err<nom::error::Error<&str>>> {
    PARSE_DEPTH.with(|depth| {
        let next = depth.get().saturating_add(1);
        if next > MAX_QUERY_NESTING_DEPTH {
            Err(nom::Err::Failure(nom::error::Error::new(
                input,
                nom::error::ErrorKind::TooLarge,
            )))
        } else {
            depth.set(next);
            Ok(ParseDepthGuard)
        }
    })
}

fn is_depth_error(error: &nom::Err<nom::error::Error<&str>>) -> bool {
    matches!(error, nom::Err::Failure(err) if err.code == nom::error::ErrorKind::TooLarge)
}

fn depth_error_message() -> String {
    format!("Query nesting too deep: maximum nesting depth is {MAX_QUERY_NESTING_DEPTH}")
}

/// Parses a full query pipeline into a vector of stages.
/// Example input: `from("logs") | filter(status == "error") | limit(10)`
fn split_pipeline_stages(input: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth_paren: i32 = 0;
    let mut depth_bracket: i32 = 0;
    let mut depth_brace: i32 = 0;
    let mut quote_char: Option<char> = None;
    let mut escaped = false;
    let mut last = 0;
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i] as char;
        if let Some(q) = quote_char {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == q {
                quote_char = None;
            }
        } else if c == '"' {
            quote_char = Some(c);
        } else {
            match c {
                '(' => depth_paren += 1,
                ')' => depth_paren -= 1,
                '[' => depth_bracket += 1,
                ']' => depth_bracket -= 1,
                '{' => depth_brace += 1,
                '}' => depth_brace -= 1,
                '|' if depth_paren == 0 && depth_bracket == 0 && depth_brace == 0 => {
                    parts.push(input[last..i].trim());
                    last = i + 1;
                }
                _ => {}
            }
        }
        i += 1;
    }
    parts.push(input[last..].trim());
    parts
}

/// Parsed `tail("stream"[, after(N)])` subscription form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TailQuery {
    pub(crate) stream_name: String,
    pub(crate) after_sequence: Option<u64>,
}

fn parse_after_sequence_arg(input: &str) -> Result<u64, String> {
    let trimmed = input.trim();
    let rest = trimmed
        .strip_prefix("after")
        .ok_or_else(|| "expected after(<sequence>)".to_string())?;
    let rest = rest.trim_start();
    let inner = rest
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(|| "expected after(<sequence>)".to_string())?;
    let digits = inner.trim();
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err("after(...) requires a non-negative integer sequence".to_string());
    }
    digits
        .parse::<u64>()
        .map_err(|_| "after(...) sequence is out of range".to_string())
}

fn split_tail_args(inner: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut start = 0usize;
    let mut depth = 0i32;
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for (i, c) in inner.char_indices() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == q {
                quote = None;
            }
            continue;
        }
        match c {
            '"' | '\'' => quote = Some(c),
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => depth -= 1,
            ',' if depth == 0 => {
                args.push(inner[start..i].trim().to_string());
                start = i + 1;
            }
            _ => {}
        }
    }
    args.push(inner[start..].trim().to_string());
    args
}

fn parse_tail_stream_literal(input: &str) -> Result<String, String> {
    let trimmed = input.trim();
    if trimmed.starts_with('"') {
        let (remaining, value) = parse_string_literal(trimmed)
            .map_err(|_| "expected a quoted stream name".to_string())?;
        if !remaining.trim().is_empty() {
            return Err("unexpected text after stream name".to_string());
        }
        return Ok(value);
    }
    if !trimmed.starts_with('\'') || !trimmed.ends_with('\'') || trimmed.len() < 2 {
        return Err("expected a quoted stream name".to_string());
    }
    let inner = &trimmed[1..trimmed.len() - 1];
    let mut value = String::new();
    let mut escaped = false;
    for c in inner.chars() {
        if escaped {
            value.push(c);
            escaped = false;
        } else if c == '\\' {
            escaped = true;
        } else {
            value.push(c);
        }
    }
    if escaped {
        return Err("unterminated escape in stream name".to_string());
    }
    Ok(value)
}

/// Parse the raw `tail(...)` subscription form. Returns `None` when the input
/// is not a `tail(...)` query.
pub(crate) fn parse_tail_query(input: &str) -> Option<Result<TailQuery, String>> {
    let trimmed = input.trim();
    let rest = trimmed.strip_prefix("tail")?;
    let rest = rest.trim_start();
    if !rest.starts_with('(') {
        return None;
    }
    Some(parse_tail_query_inner(rest))
}

fn parse_tail_query_inner(input: &str) -> Result<TailQuery, String> {
    let inner = input
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .ok_or_else(|| "expected tail(\"stream\"[, after(N)])".to_string())?;
    let args = split_tail_args(inner);
    if args.is_empty() || args[0].is_empty() {
        return Err("tail(...) requires a stream name".to_string());
    }
    if args.len() > 2 {
        return Err("tail(...) accepts at most a stream name and after(N)".to_string());
    }
    let stream_name = parse_tail_stream_literal(&args[0])?;
    let after_sequence = match args.len() {
        1 => None,
        2 => {
            if args[1].is_empty() {
                return Err("tail(...) has a trailing comma".to_string());
            }
            Some(parse_after_sequence_arg(&args[1])?)
        }
        _ => return Err("tail(...) accepts at most a stream name and after(N)".to_string()),
    };
    Ok(TailQuery {
        stream_name,
        after_sequence,
    })
}

pub fn parse_pipeline(input: &str) -> Result<Vec<PipelineStage>, String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    // Split by pipe '|' (quote/bracket-aware) and parse each stage
    let mut stages = Vec::new();
    let parts = split_pipeline_stages(trimmed);

    for part in parts {
        let part_trimmed = part.trim();
        if part_trimmed.is_empty() {
            return Err("Empty pipeline stage or trailing/consecutive pipe '|'".to_string());
        }
        match parse_stage(part_trimmed) {
            Err(e) if is_depth_error(&e) => return Err(depth_error_message()),
            Ok((remaining, stage)) => {
                let rem_trimmed = remaining.trim();
                if !rem_trimmed.is_empty() {
                    return Err(format!(
                        "Unexpected trailing characters '{}' in stage '{}'",
                        rem_trimmed, part_trimmed
                    ));
                }
                // Validate sequence step count limit
                if let PipelineStage::Sequence { ref steps, .. } = stage
                    && steps.len() > 10
                {
                    return Err(
                        "Sequence pattern too complex: maximum 10 steps allowed".to_string()
                    );
                }
                stages.push(stage);
            }
            Err(e) => return Err(format!("Parse error in stage '{}': {:?}", part_trimmed, e)),
        }
    }

    let recall_positions: Vec<usize> = stages
        .iter()
        .enumerate()
        .filter_map(|(i, s)| {
            matches!(
                s,
                PipelineStage::Recall { .. } | PipelineStage::RecallFiltered { .. }
            )
            .then_some(i)
        })
        .collect();
    if let Some(&pos) = recall_positions.first()
        && (pos != 1
            || recall_positions.len() > 1
            || !matches!(stages.first(), Some(PipelineStage::From { .. })))
    {
        return Err("recall must come directly after from(...)".to_string());
    }

    Ok(stages)
}

fn parse_stage(input: &str) -> IResult<&str, PipelineStage> {
    alt((
        parse_recall_stage,
        parse_vector_search_stage,
        alt((
            parse_from_stage,
            parse_delete_stage,
            parse_trash_stage,
            parse_history_stage,
            parse_filter_stage,
            parse_vector_filter_stage,
            parse_map_stage,
            parse_window_stage,
            parse_limit_stage,
            parse_export_stage,
            parse_enrich_stage,
            parse_correlate_stage,
            parse_sequence_stage,
            parse_chain_stage,
            parse_distinct_stage,
            parse_get_stage,
            parse_count_stage,
            parse_sort_stage,
            parse_page_stage,
            parse_group_stage,
        )),
    ))(input)
}

fn parse_get_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("get")(input)?;
    let (input, key) = delimited(char('('), ws(parse_string_or_ident), char(')'))(input)?;
    Ok((input, PipelineStage::Get { key }))
}

fn parse_count_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("count")(input)?;
    let (input, _) = opt(delimited(char('('), multispace0, char(')')))(input)?;
    Ok((input, PipelineStage::Count))
}

fn parse_sort_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("sort")(input)?;
    let (input, (field, dir)) = delimited(
        char('('),
        ws(tuple((
            parse_identifier,
            opt(preceded(ws(char(',')), ws(alt((tag("asc"), tag("desc")))))),
        ))),
        char(')'),
    )(input)?;
    let descending = match dir {
        Some("desc") => true,
        _ => false,
    };
    Ok((input, PipelineStage::Sort { field, descending }))
}

fn parse_page_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("page")(input)?;
    let (input, stage) = delimited(
        char('('),
        alt((
            map(
                tuple((
                    tag("cursor"),
                    delimited(char('('), ws(parse_string_literal), char(')')),
                    ws(char(',')),
                    ws(parse_usize_digits),
                )),
                |(_, cursor, _, page_size)| PipelineStage::PageCursor { cursor, page_size },
            ),
            map(
                tuple((
                    ws(parse_usize_digits),
                    ws(char(',')),
                    ws(parse_usize_digits),
                )),
                |(page_number, _, page_size)| PipelineStage::Page {
                    page_number,
                    page_size,
                },
            ),
        )),
        char(')'),
    )(input)?;
    Ok((input, stage))
}

fn parse_aggregation_func(input: &str) -> IResult<&str, String> {
    alt((
        map(tuple((parse_identifier, tag("()"))), |(name, _)| {
            format!("{}()", name)
        }),
        map(
            tuple((parse_identifier, char('('), parse_identifier, char(')'))),
            |(name, _, arg, _)| format!("{}({})", name, arg),
        ),
    ))(input)
}

fn parse_group_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("group")(input)?;
    let (input, (field, _, aggregations)) = delimited(
        char('('),
        ws(tuple((
            parse_identifier,
            ws(char(',')),
            separated_list0(ws(char(',')), parse_aggregation_func),
        ))),
        char(')'),
    )(input)?;
    Ok((
        input,
        PipelineStage::Group {
            field,
            aggregations,
        },
    ))
}

// Help parsers
fn ws<I, O, E, F>(inner: F) -> impl FnMut(I) -> IResult<I, O, E>
where
    I: nom::InputTakeAtPosition,
    <I as nom::InputTakeAtPosition>::Item: nom::AsChar + Clone,
    E: nom::error::ParseError<I>,
    F: nom::Parser<I, O, E>,
{
    delimited(multispace0, inner, multispace0)
}

fn parse_digits(input: &str) -> IResult<&str, &str> {
    digit1(input)
}

fn parse_usize_digits(input: &str) -> IResult<&str, usize> {
    let (input, digits) = parse_digits(input)?;
    let value = digits.parse::<usize>().map_err(|_| {
        nom::Err::Failure(nom::error::Error::new(input, nom::error::ErrorKind::Digit))
    })?;
    Ok((input, value))
}

fn parse_tag_or(input: &str) -> IResult<&str, &str> {
    tag("or")(input)
}

fn parse_tag_and(input: &str) -> IResult<&str, &str> {
    tag("and")(input)
}

fn parse_string_literal(original: &str) -> IResult<&str, String> {
    let (input, _) = char('"')(original)?;
    let mut result = String::new();
    let mut chars = input.char_indices().peekable();
    let mut end_byte = 0;
    let mut closed = false;
    let mut json_escape = false;

    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => {
                if let Some((_, escaped)) = chars.next() {
                    match escaped {
                        '"' => result.push('"'),
                        '\\' => result.push('\\'),
                        'n' => result.push('\n'),
                        't' => result.push('\t'),
                        'r' => result.push('\r'),
                        other => {
                            json_escape |= matches!(other, 'b' | 'f' | 'u' | '/');
                            result.push('\\');
                            result.push(other);
                        }
                    }
                }
            }
            '"' => {
                end_byte = i;
                closed = true;
                break;
            }
            _ => result.push(c),
        }
    }

    if !closed {
        return Err(nom::Err::Error(nom::error::Error::new(
            input,
            nom::error::ErrorKind::Char,
        )));
    }

    if json_escape {
        // Round-trip JSON escapes emitted by typed queries, while keeping
        // legacy DSL literals with non-JSON escapes accepted as before.
        result = serde_json::from_str::<String>(&original[..end_byte + 2]).unwrap_or(result);
    }
    Ok((&input[end_byte + 1..], result))
}

fn parse_identifier(input: &str) -> IResult<&str, String> {
    let (input, head) = take_while1(|c: char| c.is_alphabetic() || c == '_')(input)?;
    let (input, tail) = take_while(|c: char| c.is_alphanumeric() || c == '_')(input)?;
    Ok((input, format!("{}{}", head, tail)))
}

fn parse_string_or_ident(input: &str) -> IResult<&str, String> {
    alt((parse_string_literal, parse_identifier))(input)
}

// Parses `from("stream_name")` or `from(stream_name)`
fn parse_from_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("from")(input)?;
    let (input, name) = delimited(char('('), ws(parse_string_or_ident), char(')'))(input)?;
    Ok((input, PipelineStage::From { stream_name: name }))
}

fn parse_delete_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("delete")(input)?;
    let (input, _) = opt(delimited(char('('), multispace0, char(')')))(input)?;
    Ok((input, PipelineStage::Delete))
}

fn parse_trash_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("trash")(input)?;
    let (input, _) = opt(delimited(char('('), multispace0, char(')')))(input)?;
    Ok((input, PipelineStage::Trash))
}

/// Parses `history()`, the opt-in view that returns every version of a stream's
/// records (including tombstones and superseded versions).
fn parse_history_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("history")(input)?;
    let (input, _) = opt(delimited(char('('), multispace0, char(')')))(input)?;
    Ok((input, PipelineStage::History))
}

fn parse_filter_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("filter")(input)?;
    let (input, expr) = delimited(char('('), ws(parse_filter_expr), char(')'))(input)?;
    Ok((input, PipelineStage::Filter { expr }))
}

/// Parses `recall([<number>...], k[, predicate])`. The optional predicate uses
/// the same expression grammar as `filter(...)`. Zero k is rejected at execution time.
fn parse_recall_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("recall")(input)?;
    let (input, _) = char('(')(input)?;
    let (input, query_val) = ws(parse_data_value)(input)?;
    let (input, _) = char(',')(input)?;
    let (input, k_str) = ws(parse_digits)(input)?;
    let (input, predicate) = opt(preceded(char(','), ws(parse_filter_expr)))(input)?;
    let (input, _) = char(')')(input)?;

    let query = match &query_val {
        DataValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let value = match item {
                    DataValue::Int(i) => *i as f32,
                    DataValue::UInt(u) => *u as f32,
                    DataValue::Float(f) => f.into_inner() as f32,
                    _ => {
                        return Err(nom::Err::Error(nom::error::Error::new(
                            input,
                            nom::error::ErrorKind::Verify,
                        )));
                    }
                };
                out.push(value);
            }
            out
        }
        _ => {
            return Err(nom::Err::Error(nom::error::Error::new(
                input,
                nom::error::ErrorKind::Verify,
            )));
        }
    };
    let k = match k_str.parse::<usize>() {
        Ok(k) => k,
        Err(_) => {
            return Err(nom::Err::Error(nom::error::Error::new(
                input,
                nom::error::ErrorKind::Digit,
            )));
        }
    };
    let stage = match predicate {
        Some(expr) => PipelineStage::RecallFiltered { query, k, expr },
        None => PipelineStage::Recall { query, k },
    };
    Ok((input, stage))
}

/// Parses `vector_search(field, [<int8>...], k)` (zero k is rejected at execution).
fn parse_vector_search_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("vector_search")(input)?;
    let (input, _) = char('(')(input)?;
    let (input, field) = ws(parse_identifier)(input)?;
    let (input, _) = char(',')(input)?;
    let (input, query_val) = ws(parse_data_value)(input)?;
    let (input, _) = char(',')(input)?;
    let (input, k_str) = ws(parse_digits)(input)?;
    let (input, _) = char(')')(input)?;

    let query_vector = match crate::executor::to_vector_strict(&query_val) {
        Ok(v) => v,
        Err(_) => {
            return Err(nom::Err::Error(nom::error::Error::new(
                input,
                nom::error::ErrorKind::Verify,
            )));
        }
    };
    let top_k = match k_str.parse::<usize>() {
        Ok(k) => k,
        Err(_) => {
            return Err(nom::Err::Error(nom::error::Error::new(
                input,
                nom::error::ErrorKind::Digit,
            )));
        }
    };
    Ok((
        input,
        PipelineStage::VectorSearch {
            field,
            query_vector,
            top_k,
        },
    ))
}

fn parse_vector_filter_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("vector_filter")(input)?;
    let (input, _) = char('(')(input)?;
    let (input, field) = ws(parse_identifier)(input)?;
    let (input, _) = char(',')(input)?;
    let (input, query_val) = ws(parse_data_value)(input)?;
    let (input, _) = char(',')(input)?;
    let (input, threshold_val) = ws(parse_data_value)(input)?;
    let (input, _) = char(')')(input)?;

    let query_vector = match crate::executor::to_vector_strict(&query_val) {
        Ok(v) => v,
        Err(_) => {
            return Err(nom::Err::Error(nom::error::Error::new(
                input,
                nom::error::ErrorKind::Verify,
            )));
        }
    };

    let threshold = match threshold_val {
        DataValue::Float(f) => f,
        DataValue::Int(i) => OrderedFloat(i as f64),
        DataValue::UInt(u) => OrderedFloat(u as f64),
        _ => {
            return Err(nom::Err::Error(nom::error::Error::new(
                input,
                nom::error::ErrorKind::Tag,
            )));
        }
    };

    Ok((
        input,
        PipelineStage::VectorFilter {
            field,
            query_vector,
            threshold,
        },
    ))
}

fn parse_filter_expr(input: &str) -> IResult<&str, FilterExpr> {
    parse_or_expr(input)
}

fn parse_or_expr(input: &str) -> IResult<&str, FilterExpr> {
    let (mut input, first) = parse_and_expr(input)?;
    let mut terms = vec![first];
    while let Ok((next_input, _)) = ws(parse_tag_or)(input) {
        let (next_input, right) = parse_and_expr(next_input)?;
        terms.push(right);
        input = next_input;
    }
    let expr = if terms.len() == 1 {
        terms.pop().unwrap()
    } else {
        combine_filter_exprs(terms, false)
    };
    Ok((input, expr))
}

fn parse_and_expr(input: &str) -> IResult<&str, FilterExpr> {
    let (mut input, first) = parse_primary_expr(input)?;
    let mut terms = vec![first];
    while let Ok((next_input, _)) = ws(parse_tag_and)(input) {
        let (next_input, right) = parse_primary_expr(next_input)?;
        terms.push(right);
        input = next_input;
    }
    let expr = if terms.len() == 1 {
        terms.pop().unwrap()
    } else {
        combine_filter_exprs(terms, true)
    };
    Ok((input, expr))
}

fn parse_not_expr(input: &str) -> IResult<&str, FilterExpr> {
    let (input, _) = tag("not")(input)?;
    let (input, _) = multispace0(input)?;
    let (input, expr) = parse_primary_expr(input)?;
    Ok((
        input,
        FilterExpr::Not {
            expr: Box::new(expr),
        },
    ))
}

fn parse_primary_expr(input: &str) -> IResult<&str, FilterExpr> {
    let _depth = enter_parse_depth(input)?;
    alt((
        parse_not_expr,
        delimited(char('('), ws(parse_filter_expr), char(')')),
        parse_simple_filter_expr,
    ))(input)
}

fn parse_field_path(input: &str) -> IResult<&str, String> {
    let (input, parts) = separated_list1(char('.'), parse_identifier)(input)?;
    Ok((input, parts.join(".")))
}

fn parse_simple_filter_expr(input: &str) -> IResult<&str, FilterExpr> {
    let (input, (field, op, val)) =
        tuple((ws(parse_field_path), ws(parse_op), ws(parse_data_value)))(input)?;
    Ok((
        input,
        FilterExpr::Simple {
            field,
            operator: op,
            value: val,
        },
    ))
}

fn parse_op(input: &str) -> IResult<&str, Op> {
    alt((
        value(Op::Eq, tag("==")),
        value(Op::NotEq, tag("!=")),
        value(Op::GtEq, tag(">=")),
        value(Op::LtEq, tag("<=")),
        value(Op::Gt, tag(">")),
        value(Op::Lt, tag("<")),
        value(Op::In, tag("in")),
        value(Op::StartsWith, tag("startsWith")),
        value(Op::Contains, tag("contains")),
        value(Op::EndsWith, tag("endsWith")),
        value(Op::Between, tag("between")),
    ))(input)
}

fn parse_array_literal(input: &str) -> IResult<&str, DataValue> {
    let (input, elements) = delimited(
        char('['),
        ws(separated_list0(ws(char(',')), parse_data_value)),
        char(']'),
    )(input)?;
    Ok((input, DataValue::Array(elements)))
}

/// Parses `vec([<int8>, ...])` into a native `DataValue::Vector`.
///
/// Rejects floating-point and out-of-range elements: vectors are int8 only.
fn parse_vec_literal(input: &str) -> IResult<&str, DataValue> {
    let (input, _) = tag("vec")(input)?;
    let (input, _) = char('(')(input)?;
    let (input, arr) = ws(parse_array_literal)(input)?;
    let (input, _) = char(')')(input)?;
    match crate::executor::to_vector_strict(&arr) {
        Ok(v) => Ok((input, DataValue::Vector(v))),
        Err(_) => Err(nom::Err::Error(nom::error::Error::new(
            input,
            nom::error::ErrorKind::Verify,
        ))),
    }
}

fn parse_data_value(input: &str) -> IResult<&str, DataValue> {
    let _depth = enter_parse_depth(input)?;
    alt((
        parse_vec_literal,
        map(parse_string_literal, DataValue::String),
        value(DataValue::Null, tag("null")),
        value(DataValue::Bool(true), tag("true")),
        value(DataValue::Bool(false), tag("false")),
        parse_number,
        parse_array_literal,
    ))(input)
}

fn parse_number(input: &str) -> IResult<&str, DataValue> {
    let (input, sign) = opt(char('-'))(input)?;
    let (input, whole) = digit1(input)?;
    let (input, fraction) = opt(preceded(char('.'), digit1))(input)?;
    let (input, exponent) = opt(tuple((one_of("eE"), opt(one_of("+-")), digit1)))(input)?;

    let is_negative = sign.is_some();
    let is_float = fraction.is_some() || exponent.is_some();
    let mut val_str = String::new();
    if is_negative {
        val_str.push('-');
    }
    val_str.push_str(whole);
    if let Some(frac) = fraction {
        val_str.push('.');
        val_str.push_str(frac);
    }
    if let Some((exp_char, exp_sign, exp_digits)) = exponent {
        val_str.push(exp_char);
        if let Some(exp_sign) = exp_sign {
            val_str.push(exp_sign);
        }
        val_str.push_str(exp_digits);
    }

    if is_float {
        let val = val_str.parse::<f64>().map_err(|_| {
            nom::Err::Error(nom::error::Error::new(input, nom::error::ErrorKind::Float))
        })?;
        Ok((input, DataValue::Float(OrderedFloat(val))))
    } else if is_negative {
        let val = val_str.parse::<i64>().map_err(|_| {
            nom::Err::Error(nom::error::Error::new(input, nom::error::ErrorKind::Digit))
        })?;
        Ok((input, DataValue::Int(val)))
    } else if let Ok(val) = val_str.parse::<u64>() {
        Ok((input, DataValue::UInt(val)))
    } else {
        let val = val_str.parse::<i64>().map_err(|_| {
            nom::Err::Error(nom::error::Error::new(input, nom::error::ErrorKind::Digit))
        })?;
        Ok((input, DataValue::Int(val)))
    }
}

/// Parses `distinct(field)` or `distinct("field")`
fn parse_distinct_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("distinct")(input)?;
    let (input, field) = delimited(char('('), ws(parse_string_or_ident), char(')'))(input)?;
    Ok((input, PipelineStage::Distinct { field }))
}

// Parses `map(field1, field2, ...)`
fn parse_map_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("map")(input)?;
    let (input, projections) = delimited(
        char('('),
        ws(separated_list0(ws(char(',')), parse_string_or_ident)),
        char(')'),
    )(input)?;
    Ok((input, PipelineStage::Map { projections }))
}

// Parses `window(10000, average)` or `window(5000, count)`
fn parse_window_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("window")(input)?;
    let (input, (duration_str, _, strategy_str)) = delimited(
        char('('),
        ws(tuple((digit1, ws(char(',')), parse_identifier))),
        char(')'),
    )(input)?;

    // A number too large for u64/i64, or a zero-length window, is a parse error
    // (not a panic: release builds abort on panic).
    let duration_ms = match duration_str.parse::<u64>() {
        Ok(ms) if ms > 0 && ms <= i64::MAX as u64 => ms,
        _ => {
            return Err(nom::Err::Failure(nom::error::Error::new(
                input,
                nom::error::ErrorKind::Verify,
            )));
        }
    };
    let strategy = match strategy_str.to_lowercase().as_str() {
        "count" => AggregateStrategy::Count,
        "sum" => AggregateStrategy::Sum,
        "average" | "avg" => AggregateStrategy::Average,
        _ => {
            return Err(nom::Err::Error(nom::error::Error::new(
                input,
                nom::error::ErrorKind::Tag,
            )));
        }
    };

    Ok((
        input,
        PipelineStage::Window {
            duration_ms,
            strategy,
        },
    ))
}

// Parses `limit(10)`
fn parse_limit_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("limit")(input)?;
    let (input, count_str) = delimited(char('('), ws(digit1), char(')'))(input)?;
    let count = count_str.parse::<usize>().map_err(|_| {
        nom::Err::Failure(nom::error::Error::new(input, nom::error::ErrorKind::Digit))
    })?;
    Ok((input, PipelineStage::Limit { count }))
}

// Parses `export(jsonl)` or `export("csv")`
fn parse_export_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("export")(input)?;
    let (input, format_str) = delimited(char('('), ws(parse_string_or_ident), char(')'))(input)?;
    let format = match format_str.to_lowercase().as_str() {
        "jsonl" => ExportFormat::Jsonl,
        "csv" => ExportFormat::Csv,
        "msgpack" | "messagepack" => ExportFormat::MsgPack,
        _ => {
            return Err(nom::Err::Error(nom::error::Error::new(
                input,
                nom::error::ErrorKind::Tag,
            )));
        }
    };
    Ok((input, PipelineStage::Export { format }))
}

// Parses `enrich(customers, customer_id)` or `enrich("customers", "customer_id")`
fn parse_enrich_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("enrich")(input)?;
    let (input, (source_stream, _, join_key)) = delimited(
        char('('),
        ws(tuple((
            parse_string_or_ident,
            ws(char(',')),
            parse_string_or_ident,
        ))),
        char(')'),
    )(input)?;

    Ok((
        input,
        PipelineStage::Enrich {
            source_stream,
            join_key,
        },
    ))
}

/// Parses `correlate("stream", "key", within: 60000)`
fn parse_correlate_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("correlate")(input)?;
    let (input, _) = char('(')(input)?;
    let (input, source_stream) = ws(parse_string_or_ident)(input)?;
    let (input, _) = ws(char(','))(input)?;
    let (input, join_key) = ws(parse_string_or_ident)(input)?;
    let (input, _) = ws(char(','))(input)?;
    let (input, _) = ws(tag("within"))(input)?;
    let (input, _) = ws(char(':'))(input)?;
    let (input, within_str) = ws(parse_digits)(input)?;
    let (input, _) = char(')')(input)?;

    let within_ms = within_str.parse::<u64>().map_err(|_| {
        nom::Err::Error(nom::error::Error::new(input, nom::error::ErrorKind::Digit))
    })?;

    Ok((
        input,
        PipelineStage::Correlate {
            source_stream,
            join_key,
            within_ms,
        },
    ))
}

fn extract_balanced_parens(input: &str) -> IResult<&str, &str> {
    // Start at depth 1 because the caller (parse_sequence_stage) has already consumed
    // the opening '(' of the sequence(...) call. Returning (depth == -1) below finds
    // the closing ')' that matches that outer opening paren.
    let mut depth: i32 = 1;
    let mut in_quotes = false;
    for (i, c) in input.char_indices() {
        if c == '"' {
            in_quotes = !in_quotes;
        } else if !in_quotes {
            match c {
                '(' => depth += 1,
                ')' => {
                    if depth == 1 {
                        return Ok((&input[i..], &input[..i]));
                    }
                    depth -= 1;
                }
                _ => {}
            }
        }
    }
    Err(nom::Err::Error(nom::error::Error::new(
        input,
        nom::error::ErrorKind::TakeWhile1,
    )))
}

/// Parses `sequence(filter_expr, then: filter_expr, ..., within: ms)`
fn parse_sequence_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("sequence")(input)?;
    let (input, _) = char('(')(input)?;
    let (input, contents) = extract_balanced_parens(input)?;
    let (input, _) = char(')')(input)?;
    let contents = contents.trim();

    // Split contents by top-level commas (respecting parentheses nesting for filter expressions)
    let mut parts = Vec::new();
    let mut depth = 0;
    let mut current = String::new();
    for c in contents.chars() {
        match c {
            '(' | '[' | '{' => {
                depth += 1;
                current.push(c);
            }
            ')' | ']' | '}' => {
                depth -= 1;
                current.push(c);
            }
            ',' if depth == 0 => {
                parts.push(current.trim().to_string());
                current = String::new();
            }
            _ => {
                current.push(c);
            }
        }
    }
    if !current.is_empty() {
        parts.push(current.trim().to_string());
    }

    if parts.len() < 2 {
        return Err(nom::Err::Error(nom::error::Error::new(
            input,
            nom::error::ErrorKind::Tag,
        )));
    }

    // Last part must be `within: <digits>`
    let within_part = parts.pop().unwrap();
    let within_ms = if let Some(rest) = within_part.strip_prefix("within:") {
        rest.trim().parse::<u64>().map_err(|_| {
            nom::Err::Error(nom::error::Error::new(input, nom::error::ErrorKind::Digit))
        })?
    } else {
        return Err(nom::Err::Error(nom::error::Error::new(
            input,
            nom::error::ErrorKind::Tag,
        )));
    };

    // First part is the initial filter expression
    let mut steps = Vec::new();
    let first_expr_str = parts.remove(0);
    let (_, first_expr) = parse_filter_expr(&first_expr_str).map_err(|e| {
        if is_depth_error(&e) {
            nom::Err::Failure(nom::error::Error::new(
                input,
                nom::error::ErrorKind::TooLarge,
            ))
        } else {
            nom::Err::Error(nom::error::Error::new(input, nom::error::ErrorKind::Tag))
        }
    })?;
    steps.push(first_expr);

    // Subsequent parts start with "then:"
    for part in parts {
        let part = part.trim();
        if let Some(rest) = part.strip_prefix("then:") {
            let expr_str = rest.trim();
            let (_, expr) = parse_filter_expr(expr_str).map_err(|e| {
                if is_depth_error(&e) {
                    nom::Err::Failure(nom::error::Error::new(
                        input,
                        nom::error::ErrorKind::TooLarge,
                    ))
                } else {
                    nom::Err::Error(nom::error::Error::new(input, nom::error::ErrorKind::Tag))
                }
            })?;
            steps.push(expr);
        } else {
            return Err(nom::Err::Error(nom::error::Error::new(
                input,
                nom::error::ErrorKind::Tag,
            )));
        }
    }

    Ok((input, PipelineStage::Sequence { steps, within_ms }))
}

/// Parses `chain("target_stream", "join_key")` or `chain(target_stream, join_key)`
fn parse_chain_stage(input: &str) -> IResult<&str, PipelineStage> {
    let (input, _) = tag("chain")(input)?;
    let (input, (target_stream, _, join_key)) = delimited(
        char('('),
        ws(tuple((
            parse_string_or_ident,
            ws(char(',')),
            parse_string_or_ident,
        ))),
        char(')'),
    )(input)?;

    Ok((
        input,
        PipelineStage::Chain {
            target_stream,
            join_key,
        },
    ))
}

fn find_outer_comma(input: &str) -> Option<usize> {
    let mut bracket_depth = 0;
    let mut paren_depth = 0;
    let mut brace_depth = 0;
    let mut quote_char: Option<char> = None;
    let mut escaped = false;
    for (i, c) in input.char_indices() {
        if let Some(q) = quote_char {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == q {
                quote_char = None;
            }
        } else if c == '"' {
            quote_char = Some(c);
        } else {
            match c {
                '[' => bracket_depth += 1,
                ']' => bracket_depth -= 1,
                '(' => paren_depth += 1,
                ')' => paren_depth -= 1,
                '{' => brace_depth += 1,
                '}' => brace_depth -= 1,
                ',' if bracket_depth == 0 && paren_depth == 0 && brace_depth == 0 => {
                    return Some(i);
                }
                _ => {}
            }
        }
    }
    None
}

fn parse_js_value(input: &str) -> IResult<&str, serde_json::Value> {
    alt((
        parse_js_vec,
        map(parse_string_literal, serde_json::Value::String),
        map(parse_number, |dv| match dv {
            DataValue::Int(i) => serde_json::Value::Number(i.into()),
            DataValue::UInt(u) => serde_json::Value::Number(u.into()),
            DataValue::Float(f) => serde_json::Number::from_f64(f.into_inner())
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            _ => serde_json::Value::Null,
        }),
        value(serde_json::Value::Bool(true), tag("true")),
        value(serde_json::Value::Bool(false), tag("false")),
        value(serde_json::Value::Null, tag("null")),
        // Unquoted identifiers are accepted as string values for backwards
        // compatibility with existing queries such as `{name: test}`.
        map(parse_identifier, serde_json::Value::String),
    ))(input)
}

fn invalid_token_message(e: &nom::error::Error<&str>) -> String {
    let bad = e.input.trim();
    if bad.is_empty() {
        "invalid JSON value".to_string()
    } else {
        format!("invalid JSON value near '{}'", bad)
    }
}

fn parse_js_error(e: nom::Err<nom::error::Error<&str>>) -> String {
    match e {
        nom::Err::Failure(err) if err.code == nom::error::ErrorKind::TooLarge => {
            depth_error_message()
        }
        nom::Err::Error(err) | nom::Err::Failure(err) => invalid_token_message(&err),
        nom::Err::Incomplete(_) => "incomplete JSON value".to_string(),
    }
}

/// Parse a complete JS/JSON value and report the offending token on failure.
fn parse_js_full(input: &str) -> Result<serde_json::Value, String> {
    match parse_js_any_val(input) {
        Ok((remaining, value)) => {
            let remaining = remaining.trim();
            if remaining.is_empty() {
                Ok(value)
            } else {
                Err(format!("unexpected trailing input '{}'", remaining))
            }
        }
        Err(e) => Err(parse_js_error(e)),
    }
}

fn parse_js_array_full(input: &str) -> Result<serde_json::Value, String> {
    match parse_js_array(input) {
        Ok((remaining, value)) => {
            let remaining = remaining.trim();
            if remaining.is_empty() {
                Ok(value)
            } else {
                Err(format!("unexpected trailing input '{}'", remaining))
            }
        }
        Err(e) => Err(parse_js_error(e)),
    }
}

fn parse_batch_entries(input: &str) -> Result<Vec<(String, serde_json::Value)>, String> {
    let value = parse_js_array_full(input)?;
    let serde_json::Value::Array(arr) = value else {
        return Err("batch must be an array".to_string());
    };
    let mut batch = Vec::with_capacity(arr.len());
    for item in arr {
        let serde_json::Value::Array(pair) = item else {
            return Err("batch entries must be [key, value]".to_string());
        };
        if pair.len() != 2 {
            return Err("batch entries must be [key, value]".to_string());
        }
        let key = match &pair[0] {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        batch.push((key, pair[1].clone()));
    }
    Ok(batch)
}

fn parse_key_expr(input: &str) -> Result<String, String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err("empty key".to_string());
    }
    if trimmed.starts_with('\'') {
        return Err(format!(
            "invalid key '{}': single-quoted strings are not supported",
            trimmed
        ));
    }
    if trimmed.starts_with('"') {
        return match parse_string_literal(trimmed) {
            Ok((remaining, key)) if remaining.trim().is_empty() => Ok(key),
            _ => Err(format!("invalid key '{}'", trimmed)),
        };
    }
    // Preserve the historical behaviour of accepting bare keys verbatim.
    Ok(trimmed.to_string())
}

fn parse_js_array(input: &str) -> IResult<&str, serde_json::Value> {
    let (input, elements) = delimited(
        char('['),
        ws(separated_list0(ws(char(',')), parse_js_any_val)),
        char(']'),
    )(input)?;
    Ok((input, serde_json::Value::Array(elements)))
}

/// Parses `vec([<int8>, ...])` in an insert-value position into the `{"$vec":[...]}`
/// JSON tag, which the JSON→DataValue conversion turns into `DataValue::Vector`.
/// This is what makes a native vector writable through the DSL and REST/ingest.
fn parse_js_vec(input: &str) -> IResult<&str, serde_json::Value> {
    let (input, _) = tag("vec")(input)?;
    let (input, _) = char('(')(input)?;
    let (input, arr) = ws(parse_js_array)(input)?;
    let (input, _) = char(')')(input)?;
    let valid = arr
        .as_array()
        .map(|a| {
            a.iter()
                .all(|e| e.as_i64().map(|n| i8::try_from(n).is_ok()).unwrap_or(false))
        })
        .unwrap_or(false);
    if !valid {
        return Err(nom::Err::Error(nom::error::Error::new(
            input,
            nom::error::ErrorKind::Verify,
        )));
    }
    let mut map = serde_json::Map::new();
    map.insert(crate::types::VEC_TAG.to_string(), arr);
    Ok((input, serde_json::Value::Object(map)))
}

fn parse_js_object(input: &str) -> IResult<&str, serde_json::Value> {
    let (input, pairs) = delimited(
        char('{'),
        ws(separated_list0(
            ws(char(',')),
            tuple((
                ws(parse_string_or_ident),
                ws(char(':')),
                ws(parse_js_any_val),
            )),
        )),
        char('}'),
    )(input)?;
    let mut map = serde_json::Map::new();
    for (k, _, v) in pairs {
        map.insert(k, v);
    }
    Ok((input, serde_json::Value::Object(map)))
}

fn parse_js_any_val(input: &str) -> IResult<&str, serde_json::Value> {
    let _depth = enter_parse_depth(input)?;
    alt((parse_js_object, parse_js_array, parse_js_value))(input)
}

pub fn parse_query(input: &str) -> Result<Query, String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err("Empty query".to_string());
    }
    let _depth = enter_parse_depth(trimmed).map_err(|_| depth_error_message())?;

    // explain("...") or explain('...')
    if trimmed.starts_with("explain(") && trimmed.ends_with(')') {
        let inner_str = trimmed["explain(".len()..trimmed.len() - 1].trim();
        // Strip surrounding quotes if present
        let query_str = if inner_str.len() >= 2
            && ((inner_str.starts_with('"') && inner_str.ends_with('"'))
                || (inner_str.starts_with('\'') && inner_str.ends_with('\'')))
        {
            &inner_str[1..inner_str.len() - 1]
        } else {
            inner_str
        };
        let inner_query = parse_query(query_str)?;
        return Ok(Query::Explain {
            inner_query: Box::new(inner_query),
        });
    }

    // backup("name") — online hot backup into the engine's backup root.
    if trimmed.starts_with("backup")
        && let Ok((remaining, name)) = delimited(
            tuple((tag("backup"), ws(char('(')))),
            ws(parse_string_or_ident),
            char(')'),
        )(trimmed)
        && remaining.trim().is_empty()
    {
        return Ok(Query::Backup { name });
    }

    // shred_tenant("acme") — crypto-shred a tenant (admin only).
    if trimmed.starts_with("shred_tenant")
        && let Ok((remaining, tenant)) = delimited(
            tuple((tag("shred_tenant"), ws(char('(')))),
            ws(parse_string_or_ident),
            char(')'),
        )(trimmed)
        && remaining.trim().is_empty()
    {
        return Ok(Query::ShredTenant { tenant });
    }

    // rotate_tenant_key("acme") — new data key for new writes (admin only).
    if trimmed.starts_with("rotate_tenant_key")
        && let Ok((remaining, tenant)) = delimited(
            tuple((tag("rotate_tenant_key"), ws(char('(')))),
            ws(parse_string_or_ident),
            char(')'),
        )(trimmed)
        && remaining.trim().is_empty()
    {
        return Ok(Query::RotateTenantKey { tenant });
    }

    if trimmed == "streams"
        || trimmed == "streams()"
        || (trimmed.starts_with("streams(")
            && trimmed.ends_with(")")
            && trimmed["streams(".len()..trimmed.len() - 1]
                .trim()
                .is_empty())
    {
        return Ok(Query::ListStreams);
    }

    if trimmed == "status"
        || trimmed == "status()"
        || (trimmed.starts_with("status(")
            && trimmed.ends_with(")")
            && trimmed["status(".len()..trimmed.len() - 1]
                .trim()
                .is_empty())
    {
        return Ok(Query::Status);
    }

    if trimmed.starts_with("drop")
        && let Ok((remaining, stream_name)) = delimited(
            tuple((tag("drop"), char('('))),
            ws(parse_string_or_ident),
            char(')'),
        )(trimmed)
    {
        if remaining.trim().is_empty() {
            return Ok(Query::Drop { stream_name });
        } else {
            return Err(format!(
                "Unexpected trailing characters after drop: '{}'",
                remaining.trim()
            ));
        }
    }

    let mut dot_index = None;
    let mut bracket_depth = 0;
    let mut paren_depth = 0;
    let mut brace_depth = 0;
    let mut quote_char: Option<char> = None;
    let mut escaped = false;
    // `dot_index` is a byte offset into `trimmed` (it is used to slice it), so
    // walk byte positions, not char positions: non-ASCII text before the dot
    // would otherwise split mid-character and panic.
    for (i, c) in trimmed.char_indices() {
        if let Some(q) = quote_char {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == q {
                quote_char = None;
            }
        } else if c == '"' {
            quote_char = Some(c);
        } else {
            match c {
                '[' => bracket_depth += 1,
                ']' => bracket_depth -= 1,
                '(' => paren_depth += 1,
                ')' => paren_depth -= 1,
                '{' => brace_depth += 1,
                '}' => brace_depth -= 1,
                '.' if bracket_depth == 0 && paren_depth == 0 && brace_depth == 0 => {
                    let rest = &trimmed[i..];
                    if rest.starts_with(".update")
                        || rest.starts_with(".delete")
                        || rest.starts_with(".empty")
                        || rest.starts_with(".insert")
                        || rest.starts_with(".upsert")
                        || rest.starts_with(".listen")
                        || rest.starts_with(".remember")
                        || rest.starts_with(".forget")
                    {
                        dot_index = Some(i);
                    }
                }
                _ => {}
            }
        }
    }

    if let Some(idx) = dot_index {
        let pipeline_part = trimmed[..idx].trim();
        let action_part = trimmed[idx..].trim();

        // .listen() is a subscription qualifier. Parse as Query::Listen.
        // The remaining pipeline before .listen() is the subscription query.
        if let Some(args) = action_part.strip_prefix(".listen") {
            let inner = args
                .trim()
                .strip_prefix('(')
                .and_then(|s| s.strip_suffix(')'))
                .ok_or_else(|| {
                    "Expected .listen() or .listen(after(<sequence>)) without trailing input"
                        .to_string()
                })?
                .trim();
            let after_sequence = if inner.is_empty() {
                None
            } else {
                Some(parse_after_sequence_arg(inner).map_err(|e| format!(".listen: {e}"))?)
            };
            let pipeline = parse_pipeline(pipeline_part)?;
            return Ok(Query::Listen {
                pipeline,
                after_sequence,
            });
        }

        let pipeline = parse_pipeline(pipeline_part)?;

        if action_part.starts_with(".delete") {
            let arg_str = action_part.strip_prefix(".delete").unwrap().trim();
            if arg_str.starts_with('(') && arg_str.ends_with(')') {
                let inner = arg_str[1..arg_str.len() - 1].trim();
                if !inner.is_empty()
                    && pipeline.len() == 1
                    && let PipelineStage::From { stream_name } = &pipeline[0]
                {
                    let key = parse_key_expr(inner).map_err(|e| format!("Delete action: {}", e))?;
                    return Ok(Query::DeleteKey {
                        stream_name: stream_name.clone(),
                        key,
                    });
                }
            }
            return Ok(Query::PipelineDelete { pipeline });
        } else if action_part.starts_with(".remember") {
            if pipeline.len() == 1
                && let PipelineStage::From { stream_name } = &pipeline[0]
            {
                let arg_str = action_part.strip_prefix(".remember").unwrap().trim();
                if arg_str.starts_with('(') && arg_str.ends_with(')') {
                    let inner = arg_str[1..arg_str.len() - 1].trim();
                    let value =
                        parse_js_full(inner).map_err(|e| format!("Remember action: {}", e))?;
                    if !value.is_object() {
                        return Err(format!(
                            "Remember action: expected an object, got '{}'",
                            inner
                        ));
                    }
                    return Ok(Query::Remember {
                        stream_name: stream_name.clone(),
                        value,
                    });
                }
            }
            return Err("Remember action must be applied directly to from(stream)".to_string());
        } else if action_part.starts_with(".forget") {
            if pipeline.len() == 1
                && let PipelineStage::From { stream_name } = &pipeline[0]
            {
                let arg_str = action_part.strip_prefix(".forget").unwrap().trim();
                if arg_str.starts_with('(') && arg_str.ends_with(')') {
                    let inner = arg_str[1..arg_str.len() - 1].trim();
                    if !inner.is_empty() {
                        let key =
                            parse_key_expr(inner).map_err(|e| format!("Forget action: {}", e))?;
                        return Ok(Query::Forget {
                            stream_name: stream_name.clone(),
                            key,
                        });
                    }
                }
            }
            return Err("Forget action must be applied directly to from(stream)".to_string());
        } else if action_part.starts_with(".empty") {
            if pipeline.len() == 1
                && let PipelineStage::From { stream_name } = &pipeline[0]
            {
                return Ok(Query::Empty {
                    stream_name: stream_name.clone(),
                });
            }
            return Err("Empty action must be applied directly to from(stream)".to_string());
        } else if action_part.starts_with(".insert") {
            if pipeline.len() == 1
                && let PipelineStage::From { stream_name } = &pipeline[0]
            {
                let arg_str = action_part.strip_prefix(".insert").unwrap().trim();
                if arg_str.starts_with('(') && arg_str.ends_with(')') {
                    let inner = arg_str[1..arg_str.len() - 1].trim();
                    if inner.starts_with('[') {
                        let batch = parse_batch_entries(inner)
                            .map_err(|e| format!("Insert action: {}", e))?;
                        return Ok(Query::InsertBatch {
                            stream_name: stream_name.clone(),
                            batch,
                        });
                    } else if let Some(comma_idx) = find_outer_comma(inner) {
                        let key = parse_key_expr(&inner[..comma_idx])
                            .map_err(|e| format!("Insert action: {}", e))?;
                        let val_part = inner[comma_idx + 1..].trim();
                        let value =
                            parse_js_full(val_part).map_err(|e| format!("Insert action: {}", e))?;
                        return Ok(Query::Insert {
                            stream_name: stream_name.clone(),
                            key,
                            value,
                        });
                    }
                }
            }
            return Err("Insert action must be applied directly to from(stream)".to_string());
        } else if action_part.starts_with(".upsert") {
            if pipeline.len() == 1
                && let PipelineStage::From { stream_name } = &pipeline[0]
            {
                let arg_str = action_part.strip_prefix(".upsert").unwrap().trim();
                if arg_str.starts_with('(') && arg_str.ends_with(')') {
                    let inner = arg_str[1..arg_str.len() - 1].trim();
                    if inner.starts_with('[') {
                        let batch = parse_batch_entries(inner)
                            .map_err(|e| format!("Upsert action: {}", e))?;
                        return Ok(Query::UpsertBatch {
                            stream_name: stream_name.clone(),
                            batch,
                        });
                    } else if let Some(comma_idx) = find_outer_comma(inner) {
                        let key = parse_key_expr(&inner[..comma_idx])
                            .map_err(|e| format!("Upsert action: {}", e))?;
                        let val_part = inner[comma_idx + 1..].trim();
                        let value =
                            parse_js_full(val_part).map_err(|e| format!("Upsert action: {}", e))?;
                        return Ok(Query::Upsert {
                            stream_name: stream_name.clone(),
                            key,
                            value,
                        });
                    }
                }
            }
            return Err("Upsert action must be applied directly to from(stream)".to_string());
        } else if action_part.starts_with(".update") {
            let arg_str = action_part.strip_prefix(".update").unwrap().trim();
            if arg_str.starts_with('(') && arg_str.ends_with(')') {
                let inner = arg_str[1..arg_str.len() - 1].trim();
                if pipeline.len() == 1
                    && let PipelineStage::From { stream_name } = &pipeline[0]
                    && let Some(comma_idx) = find_outer_comma(inner)
                {
                    let key = parse_key_expr(&inner[..comma_idx])
                        .map_err(|e| format!("Update action: {}", e))?;
                    let val_part = inner[comma_idx + 1..].trim();
                    let value =
                        parse_js_full(val_part).map_err(|e| format!("Update action: {}", e))?;
                    return Ok(Query::Update {
                        stream_name: stream_name.clone(),
                        key,
                        value,
                    });
                }
                let value = parse_js_full(inner).map_err(|e| format!("Update action: {}", e))?;
                return Ok(Query::PipelineUpdate {
                    pipeline,
                    update_value: value,
                });
            }
            return Err(format!("Update action: invalid syntax '{}'", action_part));
        }
    }

    let pipeline = parse_pipeline(trimmed)?;
    Ok(Query::Pipeline(pipeline))
}

#[cfg(test)]
mod tail_query_tests {
    use super::*;

    #[test]
    fn parses_tail_stream_and_optional_resume_sequence() {
        assert_eq!(
            parse_tail_query(r#"tail("events")"#).unwrap().unwrap(),
            TailQuery {
                stream_name: "events".to_string(),
                after_sequence: None,
            }
        );
        assert_eq!(
            parse_tail_query(r#"tail('events', after(17))"#)
                .unwrap()
                .unwrap(),
            TailQuery {
                stream_name: "events".to_string(),
                after_sequence: Some(17),
            }
        );
        assert_eq!(
            parse_tail_query(r#"tail("stream,with,comma", after(0))"#)
                .unwrap()
                .unwrap()
                .stream_name,
            "stream,with,comma"
        );
        assert!(parse_tail_query("status()").is_none());
        assert!(parse_tail_query("tail").is_none());
        for bad in [
            r#"tail("events", after(-1))"#,
            r#"tail("events", after(abc))"#,
            r#"tail("events", 3)"#,
            r#"tail("events", after(1), after(2))"#,
            r#"tail("events",)"#,
            r#"tail(events)"#,
            r#"tail("events") trailing"#,
        ] {
            let parsed = parse_tail_query(bad);
            assert!(
                parsed.is_some_and(|result| result.is_err()),
                "{bad} must be rejected as a tail query"
            );
        }
    }
}
