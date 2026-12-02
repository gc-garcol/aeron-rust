//! Hard-coded users (tutorial "Design Decisions": users 500, 501 and 502).

/// The only valid user ids (Req 4.1).
pub const VALID_USERS: [i32; 3] = [500, 501, 502];

/// `true` for a user id the cluster knows.
pub fn is_valid_user(user_id: i32) -> bool {
    VALID_USERS.contains(&user_id)
}
