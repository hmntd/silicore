/// Checks default-deny MCP tool access rules (`RFC-003 §4.1`).
///
/// - Exact entry `server:tool` always permits access regardless of `requires_explicit_grant`.
/// - Server wildcard `server:*` permits access only when `requires_explicit_grant == false`.
/// - All other calls are denied.
pub fn is_tool_permitted(
    allowlist: &[String],
    server: &str,
    tool: &str,
    requires_explicit_grant: bool,
) -> bool {
    if server.is_empty() || tool.is_empty() || tool == "*" {
        return false;
    }

    for entry in allowlist {
        let Some((perm_server, perm_tool)) = entry.split_once(':') else {
            continue;
        };
        if perm_server != server {
            continue;
        }
        if perm_tool == tool {
            return true;
        }
        if perm_tool == "*" && !requires_explicit_grant {
            return true;
        }
    }

    false
}
