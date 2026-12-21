//! Bounded, single-pass presentation of static HTML. No DOM, script execution,
//! resource loading, or DNS resolution. Links remain untrusted reference text.

use html5gum::{DefaultEmitter, StartTag, Token, Tokenizer};
use url::{Host, Url};

use super::{
    MAX_RENDERED_CHARS, MAX_RESEARCH_TITLE_BYTES, MAX_RESEARCH_URL_BYTES, is_public_web_ip,
    truncate_utf8_bytes,
};

const OUTPUT_BUDGET: usize = 4 * MAX_RENDERED_CHARS;
const MAX_LIST_DEPTH: usize = 32;

pub(super) fn extract(html: &str, final_url: &str) -> (Option<String>, String) {
    // Let the tokenizer handle raw script/style text, quoted '>' and entities.
    let mut emitter = DefaultEmitter::default();
    emitter.naively_switch_states(true);
    let base = Url::parse(final_url).ok();
    let mut writer = Markdown::default();
    let mut ignored: Option<(Vec<u8>, usize)> = None;
    let mut title = String::new();
    let mut in_title = false;

    for token in Tokenizer::new_with_emitter(html, emitter).flatten() {
        if writer.output.len() > OUTPUT_BUDGET {
            break;
        }
        if let Some((name, depth)) = &mut ignored {
            match token {
                Token::StartTag(tag) if tag.name.as_slice() == name => *depth += 1,
                Token::EndTag(tag) if tag.name.as_slice() == name => {
                    *depth -= 1;
                    if *depth == 0 {
                        ignored = None;
                    }
                }
                _ => {}
            }
            continue;
        }
        match token {
            Token::StartTag(tag) => match tag.name.as_slice() {
                b"script" | b"style" | b"noscript" | b"template" | b"iframe" | b"nav"
                | b"aside" | b"header" | b"footer" | b"svg" => {
                    if !tag.self_closing || tag.name.as_slice() == b"script" {
                        ignored = Some((tag.name.0, 1));
                    }
                }
                b"title" => in_title = true,
                _ => writer.start(&tag, base.as_ref()),
            },
            Token::EndTag(tag) if tag.name.as_slice() == b"title" => in_title = false,
            Token::EndTag(tag) => writer.end(&tag.name),
            Token::String(value) if in_title => {
                if title.is_empty() {
                    let content = String::from_utf8_lossy(&value);
                    let bounded = truncate_utf8_bytes(content.trim(), MAX_RESEARCH_TITLE_BYTES);
                    title = bounded.split_whitespace().collect::<Vec<_>>().join(" ");
                }
            }
            Token::String(value) => writer.text(&String::from_utf8_lossy(&value)),
            _ => {}
        }
    }
    if !writer.has_text {
        writer.output.clear();
    }
    (
        (!title.is_empty()).then_some(title),
        writer.output.trim_end().to_owned(),
    )
}

fn attribute<'a>(tag: &'a StartTag<()>, key: &[u8]) -> Option<&'a str> {
    std::str::from_utf8(tag.attributes.get(key)?).ok()
}

fn destination(base: &Url, href: &str) -> Option<String> {
    let href = href.trim();
    if href.is_empty() || href.starts_with('#') || href.len() > MAX_RESEARCH_URL_BYTES {
        return None;
    }
    let url = base.join(href).ok()?;
    let public = match url.host()? {
        Host::Ipv4(ip) => is_public_web_ip(ip.into()),
        Host::Ipv6(ip) => is_public_web_ip(ip.into()),
        Host::Domain(name) => {
            let host = name.trim_end_matches('.');
            host != "localhost" && !host.ends_with(".localhost")
        }
    };
    if !public
        || !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.as_str().len() > MAX_RESEARCH_URL_BYTES
    {
        return None;
    }
    Some(url.as_str().replace('(', "%28").replace(')', "%29"))
}

#[derive(Default)]
struct Markdown {
    output: String,
    has_text: bool,
    pending_space: bool,
    pre: bool,
    link: Option<String>,
    lists: Vec<Option<u64>>,
    overflow_depth: usize,
}

impl Markdown {
    fn line(&mut self) {
        self.pending_space = false;
        if !self.output.is_empty() && !self.output.ends_with('\n') {
            self.output.push('\n');
        }
    }

    fn paragraph(&mut self) {
        self.line();
        if !self.output.is_empty() && !self.output.ends_with("\n\n") {
            self.output.push('\n');
        }
    }

    fn inline(&mut self, value: &str) {
        if self.pending_space
            && !self.output.is_empty()
            && !self.output.ends_with(char::is_whitespace)
        {
            self.output.push(' ');
        }
        self.pending_space = false;
        self.output.push_str(value);
    }

    fn text(&mut self, text: &str) {
        self.has_text |= !text.trim().is_empty();
        if self.pre {
            let remaining = (OUTPUT_BUDGET + 4).saturating_sub(self.output.len());
            self.output
                .push_str(&text[..text.floor_char_boundary(remaining)]);
            return;
        }
        for ch in text.chars() {
            if self.output.len() > OUTPUT_BUDGET {
                break;
            }
            if ch.is_whitespace() {
                self.pending_space = true;
            } else {
                if self.pending_space {
                    self.inline("");
                }
                self.output.push(ch);
            }
        }
    }

    fn start(&mut self, tag: &StartTag<()>, base: Option<&Url>) {
        let name = tag.name.as_slice();
        if self.pre {
            if name == b"code"
                && self.output.ends_with("```\n")
                && let Some(lang) = attribute(tag, b"class")
                    .and_then(|classes| {
                        classes
                            .split_ascii_whitespace()
                            .find_map(|class| class.strip_prefix("language-"))
                    })
                    .filter(|lang| {
                        lang.len() <= 40
                            && lang
                                .chars()
                                .all(|ch| ch.is_ascii_alphanumeric() || "_-+#.".contains(ch))
                    })
            {
                self.output.pop();
                self.output.push_str(lang);
                self.output.push('\n');
            }
            return;
        }
        match name {
            [b'h', level @ b'1'..=b'6'] => {
                self.paragraph();
                self.output.push_str(&"#".repeat(usize::from(level - b'0')));
                self.output.push(' ');
            }
            b"p" if !self.output.ends_with("> ") => self.line(),
            b"br" | b"div" | b"section" | b"tr" => self.line(),
            b"td" | b"th" => self.pending_space = true,
            b"hr" => {
                self.paragraph();
                self.output.push_str("---\n\n");
            }
            b"blockquote" => {
                self.paragraph();
                self.output.push_str("> ");
            }
            b"a" => {
                self.link = base.and_then(|url| destination(url, attribute(tag, b"href")?));
                if self.link.is_some() {
                    self.inline("[");
                }
            }
            // Keep the caption while never emitting an auto-loading Markdown image.
            b"img" => {
                if let Some(alt) = attribute(tag, b"alt") {
                    self.text(alt);
                }
            }
            b"pre" => {
                self.pre = true;
                self.paragraph();
                self.output.push_str("```\n");
            }
            b"ul" | b"ol" => {
                self.line();
                if self.lists.len() == MAX_LIST_DEPTH {
                    self.overflow_depth += 1;
                } else {
                    let counter = (name == b"ol").then(|| {
                        attribute(tag, b"start")
                            .and_then(|value| value.parse().ok())
                            .unwrap_or(1)
                    });
                    self.lists.push(counter);
                }
            }
            b"li" => self.list_item(),
            b"b" | b"strong" => self.inline("**"),
            b"i" | b"em" => self.inline("*"),
            b"code" => self.inline("`"),
            _ => {}
        }
    }

    fn list_item(&mut self) {
        self.line();
        self.output
            .push_str(&"  ".repeat(self.lists.len().saturating_sub(1)));
        if let Some(Some(count)) = self.lists.last_mut() {
            self.output.push_str(&count.to_string());
            self.output.push_str(". ");
            *count = count.saturating_add(1);
        } else {
            self.output.push_str("- ");
        }
    }

    fn end(&mut self, name: &[u8]) {
        if self.pre {
            if name == b"pre" {
                self.pre = false;
                self.line();
                self.output.push_str("```\n\n");
            }
            return;
        }
        match name {
            [b'h', b'1'..=b'6'] | b"p" | b"blockquote" => self.paragraph(),
            b"div" | b"section" | b"li" | b"tr" => self.line(),
            b"ul" | b"ol" => {
                if self.overflow_depth != 0 {
                    self.overflow_depth -= 1;
                } else {
                    self.lists.pop();
                }
                if self.lists.is_empty() {
                    self.paragraph();
                }
            }
            b"a" => {
                if let Some(link) = self.link.take() {
                    self.output.push_str("](");
                    self.output.push_str(&link);
                    self.output.push(')');
                }
            }
            b"b" | b"strong" => self.output.push_str("**"),
            b"i" | b"em" => self.output.push('*'),
            b"code" => self.output.push('`'),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "https://example.org/docs/v1/page";

    #[test]
    fn keeps_semantics_and_resolves_references_from_final_url() {
        let (title, text) = extract(
            r#"<TITLE> A &amp; B </TITLE>
            <nav><nav>menu</nav>submenu</nav>
            <h2 data-compare="4 > 2">Release &#x2161;</h2>
            <p><strong>Now</strong> try <a href="../sample?q=1&amp;b=2"><em>example</em></a>.<br>Use <code>cmd</code></p>
            <ol start="3"><li>One<ul><li>Two</li></ul></li><li>Three</li></ol>
            <blockquote><p>Read first</p></blockquote>
            <img src="https://example.org/pixel" alt="chart">
            <footer>footer</footer>"#,
            BASE,
        );
        assert_eq!(title.as_deref(), Some("A & B"));
        assert_eq!(
            text,
            "## Release Ⅱ\n\n**Now** try [*example*](https://example.org/docs/sample?q=1&b=2).\nUse `cmd`\n\n3. One\n  - Two\n4. Three\n\n> Read first\n\nchart"
        );
    }

    #[test]
    fn preserves_indentation_and_skips_raw_text_and_non_public_links() {
        let (_, text) = extract(
            r#"
            <style>body{display:none}</style><aside>aside</aside>
            <script>const x = "</nav><title>fake</title>";</script>
            <template><p>hidden</p></template><iframe>frame</iframe>
            <pre><code class="extra language-rust">fn main() {
    assert!(2 &lt; 3);
}
</code></pre>
            <a href="javascript:noop()">link</a>
            <a href="http://user:pass@example.org">credentials</a>
            <a href="http://localhost/">local</a>
            <a href="http://127.0.0.1">loopback</a>
            <a href="http://[::1]:80">v6</a>
            <a href="data:text/html,foo">data</a>"#,
            BASE,
        );
        assert_eq!(
            text,
            "```rust\nfn main() {\n    assert!(2 < 3);\n}\n```\n\nlink credentials local loopback v6 data"
        );
    }

    #[test]
    fn bounds_untrusted_nesting_and_preserves_the_character_limit_signal() {
        let deep = "<ul>".repeat(10_000) + "<li>deep</li>" + &"</ul>".repeat(10_000);
        let (_, text) = extract(&deep, BASE);
        assert!(text.len() <= 2 * MAX_LIST_DEPTH + 4);
        assert!(text.ends_with("- deep"));
        let (_, text) = extract(&"🍒".repeat(MAX_RENDERED_CHARS + 20), BASE);
        assert!(text.len() <= OUTPUT_BUDGET + 4);
        assert!(super::super::truncate_chars(&text, MAX_RENDERED_CHARS).1);
    }
}
