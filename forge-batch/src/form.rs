//! The file in a `multipart/form-data` upload (RFC 7578), which is how the OpenAI SDKs and
//! `curl -F` send one. Reads a body that is already in memory and copies only the name.

use memchr::memmem::{self, Finder};

/// More than any client sends per part. The file's name is in there, and it is kept.
const MAX_PART_HEADERS: usize = 8 * 1024;

const MALFORMED: &str = "the multipart form is malformed or cut short";

#[derive(Debug, PartialEq)]
pub(crate) struct File<'a> {
    pub name: Option<String>,
    pub content: &'a [u8],
}

pub(crate) fn is_form(content_type: &str) -> bool {
    let media_type = content_type.split(';').next().unwrap_or_default();
    media_type
        .trim()
        .eq_ignore_ascii_case("multipart/form-data")
}

/// The one part called `file`. The others may come before or after it, and are ignored.
pub(crate) fn file<'a>(content_type: &str, body: &'a [u8]) -> Result<File<'a>, &'static str> {
    let boundary = param(content_type, "boundary")
        .filter(|b| !b.is_empty())
        .ok_or("the Content-Type of a multipart form must name its boundary")?;
    let delimiter = format!("\r\n--{boundary}");
    let finder = Finder::new(&delimiter);
    let split = |text: &'a [u8]| {
        let at = finder.find(text).ok_or(MALFORMED)?;
        Ok::<_, &'static str>((&text[..at], &text[at + delimiter.len()..]))
    };

    // The line break belongs to the delimiter, but the first one may do without.
    let mut rest = match body.strip_prefix(&delimiter.as_bytes()[2..]) {
        Some(rest) => rest,
        None => split(body)?.1,
    };
    let mut file = None;
    while !rest.starts_with(b"--") {
        let (part, following) = split(rest)?;
        rest = following;
        let (disposition, content) = split_part(part)?;
        if param(&disposition, "name").as_deref() != Some("file") {
            continue;
        }
        let name = param(&disposition, "filename").filter(|n| !n.is_empty());
        if file.replace(File { name, content }).is_some() {
            return Err("the multipart form has more than one `file`: upload them one by one");
        }
    }
    file.ok_or("the multipart form has no part named `file`")
}

/// A part's `Content-Disposition` and its content. `part` starts where its delimiter ends.
fn split_part(part: &[u8]) -> Result<(String, &[u8]), &'static str> {
    let blanks = part.iter().take_while(|b| matches!(b, b' ' | b'\t'));
    let part = &part[blanks.count()..];
    if !part.starts_with(b"\r\n") {
        return Err(MALFORMED);
    }
    let head = &part[..part.len().min(MAX_PART_HEADERS)];
    let end = memmem::find(head, b"\r\n\r\n").ok_or(MALFORMED)?;
    let disposition = String::from_utf8_lossy(&part[..end])
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(field, _)| field.trim().eq_ignore_ascii_case("content-disposition"))
        .map(|(_, value)| value.to_string())
        .unwrap_or_default();
    Ok((disposition, &part[end + 4..]))
}

/// The parameter `wanted` of a header value such as `form-data; name="file"`. Values come
/// with quotes or without: .NET writes `name=file`.
fn param(value: &str, wanted: &str) -> Option<String> {
    let (_, mut rest) = value.split_once(';')?;
    loop {
        let (key, after) = rest.split_once('=')?;
        let key = key.rsplit(';').next().unwrap_or_default().trim();
        let found = match after.trim_start().strip_prefix('"') {
            Some(quoted) => {
                let (found, after) = unquote(quoted)?;
                rest = after;
                found
            }
            None => {
                let end = after.find(';').unwrap_or(after.len());
                rest = &after[end..];
                after[..end].trim().to_string()
            }
        };
        if key.eq_ignore_ascii_case(wanted) {
            return Some(found);
        }
    }
}

/// The text up to the closing quote, and what follows it. A backslash escapes a quote or
/// another backslash; before anything else it is part of a Windows path.
fn unquote(quoted: &str) -> Option<(String, &str)> {
    let mut text = String::new();
    let mut chars = quoted.chars();
    loop {
        match chars.next()? {
            '"' => return Some((text, chars.as_str())),
            '\\' if chars.as_str().starts_with(['"', '\\']) => text.extend(chars.next()),
            c => text.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// With lines that look like a delimiter, and line ends of both kinds.
    const JSONL: &str = "{\"a\": \"--b\"}\r\n--\n\n{\"b\": 1}\n";

    fn found(content_type: &str, body: &str) -> Result<(Option<String>, String), &'static str> {
        let file = file(content_type, body.as_bytes())?;
        let content = String::from_utf8(file.content.to_vec()).unwrap();
        Ok((file.name, content))
    }

    /// The first three are as captured from the OpenAI SDKs for Python and Node and from
    /// curl. The last is what .NET is reported to send: only the boundary has quotes.
    #[test]
    fn the_file_is_found_in_what_clients_send() {
        let python = concat!(
            "--69765b19\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nbatch\r\n",
            "--69765b19\r\nContent-Disposition: form-data; name=\"file\"; filename=\"in.jsonl\"\r\n",
            "Content-Type: application/octet-stream\r\n\r\nJSONL\r\n--69765b19--\r\n"
        );
        let node = concat!(
            "--openai-iop\r\nContent-Disposition: form-data; name=\"file\"; filename=\"in.jsonl\"\r\n",
            "Content-Type: application/octet-stream\r\n\r\nJSONL\r\n--openai-iop\r\n",
            "Content-Disposition: form-data; name=\"purpose\"\r\n\r\nbatch\r\n--openai-iop--\r\n"
        );
        let curl = python.replace("--69765b19", "--------------------------MXiV");
        let dotnet = concat!(
            "--5f0c\r\nContent-Type: application/octet-stream\r\nContent-Disposition: form-data; ",
            "name=file; filename=in.jsonl; filename*=utf-8''in.jsonl\r\n\r\nJSONL\r\n--5f0c--\r\n"
        );
        for (boundary, body) in [
            ("69765b19", python),
            ("openai-iop", node),
            ("------------------------MXiV", &curl),
            ("\"5f0c\"", dotnet),
        ] {
            let content_type = format!("multipart/form-data; boundary={boundary}");
            let body = body.replace("JSONL", JSONL);
            let want = (Some("in.jsonl".to_string()), JSONL.to_string());
            assert_eq!(found(&content_type, &body), Ok(want), "{boundary}");
        }
    }

    #[test]
    fn only_a_form_is_read_as_one() {
        assert!(is_form("multipart/form-data; boundary=x"));
        assert!(is_form("Multipart/Form-Data;boundary=x"));
        // The second is what `curl --data-binary` says of any body.
        for other in ["", "application/x-www-form-urlencoded", "multipart/mixed"] {
            assert!(!is_form(other), "{other}");
        }
    }

    fn part(disposition: &str, content: &str) -> String {
        format!("--b\r\nContent-Disposition: {disposition}\r\n\r\n{content}\r\n")
    }

    #[test]
    fn names_are_read_as_clients_quote_them() {
        for (given, name) in [
            (r#"filename="a;b=c.jsonl""#, Some("a;b=c.jsonl")),
            (r#"filename="naïve.jsonl""#, Some("naïve.jsonl")),
            (r#"filename="say \"hi\".jsonl""#, Some(r#"say "hi".jsonl"#)),
            (r#"filename="C:\tmp\in.jsonl""#, Some(r"C:\tmp\in.jsonl")),
            ("FileName = in.jsonl ", Some("in.jsonl")),
            (r#"filename="""#, None),
            ("filename*=utf-8''in.jsonl", None),
        ] {
            let body = part(&format!("form-data; name=\"file\"; {given}"), "x") + "--b--";
            let want = (name.map(str::to_string), "x".to_string());
            assert_eq!(found("; boundary=b", &body), Ok(want), "{given}");
        }
    }

    #[test]
    fn a_form_may_have_a_preamble_blanks_and_an_empty_file() {
        let body =
            "ignored\r\n--b \t\r\ncontent-disposition:form-data;name=file\r\n\r\n\r\n--b--ignored";
        assert_eq!(found("; boundary=b", body), Ok((None, String::new())));
    }

    #[test]
    fn a_form_that_cannot_be_trusted_is_refused() {
        let file = part("form-data; name=\"file\"", "x");
        let other = part("form-data; name=\"purpose\"", "batch");
        let long = "n".repeat(MAX_PART_HEADERS);
        let long = part(&format!("form-data; name=file; filename={long}"), "x");
        for (body, why) in [
            (String::new(), "cut short"),
            ("{\"custom_id\": \"a\"}\n".to_string(), "cut short"),
            // An upload that broke off: half of a file is not the file.
            (file.clone(), "cut short"),
            (format!("{file}--b"), "cut short"),
            (format!("{file}--bc\r\n\r\n\r\n--b--"), "cut short"),
            (
                format!("{file}--b\r\nno end of headers\r\n--b--"),
                "cut short",
            ),
            (format!("{long}--b--"), "cut short"),
            (format!("{other}--b--"), "no part named `file`"),
            ("--b--".to_string(), "no part named `file`"),
            (format!("{file}{file}--b--"), "more than one `file`"),
        ] {
            let error = found("; boundary=b", &body).unwrap_err();
            assert!(error.contains(why), "{error}: {body:.80}");
        }
        for content_type in ["multipart/form-data", "multipart/form-data; boundary="] {
            let error = found(content_type, &file).unwrap_err();
            assert!(error.contains("boundary"), "{error}");
        }
    }
}
