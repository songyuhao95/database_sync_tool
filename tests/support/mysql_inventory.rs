#[allow(dead_code)]
pub const ALL_MYSQL_TYPES_COLUMN_COUNT: usize = 62;

#[derive(Debug)]
#[allow(dead_code)]
pub struct MysqlDeclarationExample {
    pub type_id: String,
    pub declaration: String,
    pub connectors: Vec<String>,
}

#[derive(serde::Deserialize)]
struct TypeInventory {
    types: Vec<InventoryType>,
    native_declaration_profiles: std::collections::BTreeMap<String, DeclarationProfile>,
}

#[derive(serde::Deserialize)]
struct InventoryType {
    id: String,
    declaration_profile: String,
}

#[derive(serde::Deserialize)]
struct DeclarationProfile {
    connectors: Vec<String>,
    storable: bool,
    examples: Vec<String>,
}

#[allow(dead_code)]
pub fn mysql_builtin_declaration_examples() -> Vec<MysqlDeclarationExample> {
    let inventory: TypeInventory =
        serde_json::from_str(include_str!("../../scripts/type-inventory.json"))
            .expect("canonical native type inventory is valid JSON");
    let profiles = inventory.native_declaration_profiles;
    inventory
        .types
        .into_iter()
        .filter(|native_type| native_type.id.starts_with("mysql."))
        .flat_map(|native_type| {
            let profile = profiles
                .get(&native_type.declaration_profile)
                .unwrap_or_else(|| panic!("missing profile for {}", native_type.id));
            if !profile.storable {
                return Vec::new();
            }
            profile
                .examples
                .iter()
                .map(|declaration| MysqlDeclarationExample {
                    type_id: native_type.id.clone(),
                    declaration: declaration.clone(),
                    connectors: profile.connectors.clone(),
                })
                .collect()
        })
        .collect()
}
