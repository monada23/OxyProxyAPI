use serde_json::{Map, Value};

pub fn set(body: &mut Value, path: &[&str], value: Value) {
    let Some((last, parents)) = path.split_last() else {
        *body = value;
        return;
    };
    let mut node = body;
    for key in parents {
        if !node.is_object() {
            *node = Value::Object(Map::new());
        }
        node = node
            .as_object_mut()
            .unwrap()
            .entry((*key).to_owned())
            .or_insert(Value::Null);
    }
    if !node.is_object() {
        *node = Value::Object(Map::new());
    }
    node.as_object_mut()
        .unwrap()
        .insert((*last).to_owned(), value);
}

pub fn remove(body: &mut Value, pointer: &str) -> bool {
    let Some((parent, key)) = pointer.rsplit_once('/') else {
        return false;
    };
    body.pointer_mut(parent)
        .and_then(Value::as_object_mut)
        .and_then(|parent| parent.remove(key))
        .is_some()
}

pub fn remove_empty(body: &mut Value, pointer: &str) {
    if body
        .pointer(pointer)
        .and_then(Value::as_object)
        .is_some_and(Map::is_empty)
    {
        remove(body, pointer);
    }
}
