#[derive(Debug, Clone)]
pub enum TurnStreamEvent {
    Started {
        turn_id: String,
    },
    Delta {
        turn_id: String,
        text: String,
    },
    Completed {
        turn_id: String,
        text: String,
    },
    Tool {
        method: String,
        text: String,
        command: Option<String>,
        item_id: Option<String>,
        done: bool,
    },
    Error {
        turn_id: Option<String>,
        message: String,
    },
}
