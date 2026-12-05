use serde_json::Value;

/// Edit exact parser source ranges, leaving untouched documents and encoding intact.
pub(super) fn edit_yaml(
    bytes: &[u8],
    path: &[String],
    value: Option<&Value>,
    merge: bool,
) -> Result<Vec<u8>, String> {
    super::stream::edit(bytes, path, value, merge).map_err(|error| error.to_string())
}
