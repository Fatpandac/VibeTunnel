use serde_json::Value;

pub fn looks_like_tool_payload(value: &Value) -> bool {
    value.get("command").is_some()
        || value.get("commandLine").is_some()
        || value.get("commandActions").is_some()
        || value.get("commandRequest").is_some()
}

pub fn extract_turn_status(value: &Value) -> Option<String> {
    value.get("status").and_then(Value::as_str).map(str::to_string)
}

pub fn extract_error_message_from_value(value: &Value) -> Option<String> {
    if let Some(message) = value.get("message").and_then(Value::as_str) {
        if !message.trim().is_empty() {
            return Some(message.to_string());
        }
    }
    if let Some(stderr) = value.get("stderr").and_then(Value::as_str) {
        if !stderr.trim().is_empty() {
            return Some(stderr.to_string());
        }
    }
    value.as_str().map(str::to_string)
}

pub fn extract_thread_id(value: &Value) -> Option<String> {
    value
        .get("thread")
        .and_then(|v| v.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| value.get("threadId").and_then(Value::as_str).map(str::to_string))
}

pub fn extract_turn_id(value: &Value) -> Option<String> {
    value
        .get("turn")
        .and_then(|v| v.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| value.get("turnId").and_then(Value::as_str).map(str::to_string))
}

pub fn is_turn_id_match(turn: &Value, expected_turn_id: &str) -> bool {
    turn.get("id")
        .and_then(Value::as_str)
        .is_some_and(|id| id == expected_turn_id)
}

pub fn extract_assistant_text(value: &Value) -> Option<String> {
    if let Some(turn) = value.get("turn") {
        if let Some(v) = extract_assistant_text_from_turn(turn) {
            if !v.trim().is_empty() {
                return Some(v);
            }
        }
    }

    value
        .get("result")
        .and_then(first_text_field)
        .or_else(|| extract_item_text(value))
}

pub fn extract_assistant_text_from_turn(turn: &Value) -> Option<String> {
    if let Some(items) = turn.get("items").and_then(Value::as_array) {
        let mut chunks = Vec::new();
        for item in items {
            let item_type = item.get("type").and_then(Value::as_str);
            if item_type == Some("agentMessage") {
                collect_text_field(item, "output_text", &mut chunks);
                collect_text_field(item, "text", &mut chunks);
                collect_text_field(item, "summary_text", &mut chunks);
            }
        }
        if !chunks.is_empty() {
            return Some(chunks.join("\n"));
        }
    }

    turn.get("content")
        .and_then(Value::as_array)
        .and_then(|items| first_content_text(items.as_slice()))
        .or_else(|| {
            turn.get("fragments")
                .and_then(Value::as_array)
                .and_then(|items| first_text_fragment(items.as_slice()))
        })
}

pub fn extract_turn_text_by_id(thread: &Value, turn_id: &str) -> Option<String> {
    let turns = thread.get("turns")?.as_array()?;
    for turn in turns {
        if is_turn_id_match(turn, turn_id) {
            let text = extract_turn_payload_text(turn)?;
            if !text.trim().is_empty() {
                return Some(text);
            }
        }
    }
    None
}

pub fn extract_turn_payload_text(turn: &Value) -> Option<String> {
    let mut chunks = Vec::new();

    if let Some(items) = turn.get("items").and_then(Value::as_array) {
        for item in items {
            let item_type = item.get("type").and_then(Value::as_str);
            if item_type == Some("agentMessage") {
                collect_text_field(item, "output_text", &mut chunks);
                collect_text_field(item, "text", &mut chunks);
                collect_text_field(item, "summary_text", &mut chunks);
            }
        }
        if !chunks.is_empty() {
            return Some(chunks.join("\n"));
        }
    }

    if let Some(content_text) = turn.get("content").and_then(Value::as_array) {
        let mut chunks = Vec::new();
        for item in content_text {
            if let Some(text) = item.get("text").and_then(Value::as_str) {
                if !text.trim().is_empty() {
                    chunks.push(text.to_string());
                }
            }
        }
        if !chunks.is_empty() {
            return Some(chunks.join("\n"));
        }
    }

    turn
        .get("fragments")
        .and_then(Value::as_array)
        .and_then(|fragments| first_text_fragment(fragments.as_slice()))
}

pub fn extract_item_text(item: &Value) -> Option<String> {
    if let Some(item_type) = item.get("type").and_then(Value::as_str) {
        if item_type != "agentMessage" {
            return None;
        }
    }
    if let Some(text) = item.get("text").and_then(Value::as_str) {
        return Some(text.to_string());
    }
    if let Some(content) = item.get("content") {
        if let Some(text) = first_text_field(content) {
            if !text.is_empty() {
                return Some(text);
            }
        }
    }
    first_text_field(item)
}

pub fn collect_text_field(node: &Value, field: &str, out: &mut Vec<String>) {
    match node {
        Value::Object(map) => {
            if let Some(v) = map.get(field).and_then(Value::as_str) {
                out.push(v.to_string());
            }
            for value in map.values() {
                collect_text_field(value, field, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_text_field(item, field, out);
            }
        }
        _ => {}
    }
}

pub fn first_text_field(node: &Value) -> Option<String> {
    match node {
        Value::Object(map) => {
            if let Some(v) = map.get("output_text").and_then(Value::as_str) {
                return Some(v.to_string());
            }
            if let Some(v) = map.get("text").and_then(Value::as_str) {
                return Some(v.to_string());
            }
            if let Some(v) = map.get("summary_text").and_then(Value::as_str) {
                return Some(v.to_string());
            }
            for value in map.values() {
                if let Some(text) = first_text_field(value) {
                    return Some(text);
                }
            }
        }
        Value::Array(items) => {
            for value in items {
                if let Some(text) = first_text_field(value) {
                    return Some(text);
                }
            }
        }
        _ => {}
    }
    None
}

pub fn first_text_fragment(fragments: &[Value]) -> Option<String> {
    for frag in fragments {
        if let Some(text) = frag.get("text").and_then(Value::as_str) {
            return Some(text.to_string());
        }
    }
    None
}

pub fn first_content_text(items: &[Value]) -> Option<String> {
    let mut chunks = Vec::new();
    for item in items {
        if let Some(text) = item.get("text").and_then(Value::as_str) {
            if !text.trim().is_empty() {
                chunks.push(text.to_string());
            }
        }
    }
    if chunks.is_empty() {
        None
    } else {
        Some(chunks.join("\n"))
    }
}

pub fn merge_stream_chunk(existing: &str, chunk: &str) -> String {
    if chunk.is_empty() {
        return String::new();
    }
    if existing.is_empty() {
        return chunk.to_string();
    }
    if existing == chunk || existing.ends_with(chunk) {
        return String::new();
    }
    if let Some(rest) = chunk.strip_prefix(existing) {
        return rest.to_string();
    }
    if existing.starts_with(chunk) {
        return String::new();
    }
    chunk.to_string()
}

pub fn split_text_chunks(text: &str, chunk_size: usize) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    if chars.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut start = 0;
    while start < chars.len() {
        let mut end = (start + chunk_size).min(chars.len());
        while end > start + 1
            && chars[end - 1] != '\n'
            && chars[end - 1] != '。'
            && chars[end - 1] != '！'
            && chars[end - 1] != '？'
            && chars[end - 1] != '；'
            && chars[end - 1] != '，'
        {
            end -= 1;
        }
        if end <= start {
            end = (start + chunk_size).min(chars.len());
        }
        let piece: String = chars[start..end].iter().collect();
        if !piece.is_empty() {
            out.push(piece);
        }
        start = end;
    }
    out
}
