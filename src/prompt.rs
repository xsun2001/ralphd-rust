use std::collections::BTreeMap;

use anyhow::{Result, bail};
use serde_json::Value;

#[derive(Debug, Clone)]
pub struct PromptContext {
    pub run_id: String,
    pub iteration: u64,
    pub step_id: String,
    pub sub_agent: Option<SubAgentContext>,
    pub args: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct SubAgentContext {
    pub count: usize,
    pub index0: usize,
    pub index1: usize,
    pub id: String,
}

impl PromptContext {
    pub fn to_value(&self) -> Value {
        let mut root = serde_json::Map::new();

        let mut run = serde_json::Map::new();
        run.insert("id".to_string(), Value::String(self.run_id.clone()));
        root.insert("run".to_string(), Value::Object(run));

        root.insert(
            "iteration".to_string(),
            Value::Number(serde_json::Number::from(self.iteration)),
        );

        let mut step = serde_json::Map::new();
        step.insert("id".to_string(), Value::String(self.step_id.clone()));
        root.insert("step".to_string(), Value::Object(step));

        if let Some(sub_agent) = &self.sub_agent {
            let mut sub = serde_json::Map::new();
            sub.insert(
                "count".to_string(),
                Value::Number(serde_json::Number::from(sub_agent.count as u64)),
            );
            sub.insert(
                "index0".to_string(),
                Value::Number(serde_json::Number::from(sub_agent.index0 as u64)),
            );
            sub.insert(
                "index1".to_string(),
                Value::Number(serde_json::Number::from(sub_agent.index1 as u64)),
            );
            sub.insert("id".to_string(), Value::String(sub_agent.id.clone()));
            root.insert("sub_agent".to_string(), Value::Object(sub));
        }

        let mut args = serde_json::Map::new();
        for (key, value) in &self.args {
            args.insert(key.clone(), Value::String(value.clone()));
        }
        root.insert("args".to_string(), Value::Object(args));

        Value::Object(root)
    }
}

pub fn render_template_strict(template: &str, context: &Value) -> Result<String> {
    let mut out = String::with_capacity(template.len() + 32);
    let chars = template.as_bytes();
    let mut i = 0usize;

    while i < chars.len() {
        if chars[i] == b'{' && i + 1 < chars.len() && chars[i + 1] == b'{' {
            let triple = i + 2 < chars.len() && chars[i + 2] == b'{';
            let start = if triple { i + 3 } else { i + 2 };
            let close_pattern = if triple { "}}}" } else { "}}" };
            let Some(close_idx) = template[start..].find(close_pattern) else {
                bail!("unterminated mustache placeholder in template");
            };
            let token = template[start..start + close_idx].trim();
            if token.is_empty() {
                bail!("empty mustache placeholder is not allowed");
            }
            if token.starts_with('#') || token.starts_with('/') || token.starts_with('^') {
                bail!("sections are not supported in mustache_v1 strict mode");
            }
            if token.starts_with('!') {
                i = start + close_idx + close_pattern.len();
                continue;
            }

            let value = lookup_path(context, token)
                .ok_or_else(|| anyhow::anyhow!("unknown template variable `{}`", token))?;
            if value.is_null() {
                bail!("template variable `{}` resolved to null", token);
            }

            match value {
                Value::String(s) => out.push_str(s),
                Value::Bool(v) => out.push_str(if *v { "true" } else { "false" }),
                Value::Number(n) => out.push_str(&n.to_string()),
                Value::Array(_) | Value::Object(_) => {
                    out.push_str(&serde_json::to_string(value).unwrap_or_default())
                }
                Value::Null => {}
            }

            i = start + close_idx + close_pattern.len();
        } else {
            out.push(chars[i] as char);
            i += 1;
        }
    }

    Ok(out)
}

fn lookup_path<'a>(context: &'a Value, token: &str) -> Option<&'a Value> {
    let mut current = context;
    for segment in token.split('.') {
        if segment.trim().is_empty() {
            return None;
        }
        current = current.get(segment)?;
    }
    Some(current)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{PromptContext, SubAgentContext, render_template_strict};

    #[test]
    fn renders_with_reserved_context() {
        let mut args = BTreeMap::new();
        args.insert("id".to_string(), "P1".to_string());
        args.insert("price".to_string(), "9.99".to_string());

        let context = PromptContext {
            run_id: "run-1".to_string(),
            iteration: 4,
            step_id: "price-workers".to_string(),
            sub_agent: Some(SubAgentContext {
                count: 3,
                index0: 0,
                index1: 1,
                id: "price-workers-i4-a0".to_string(),
            }),
            args,
        }
        .to_value();

        let rendered = render_template_strict(
            "Worker {{sub_agent.index1}}/{{sub_agent.count}} id={{args.id}} price={{args.price}} run={{run.id}}",
            &context,
        )
        .expect("render");

        assert_eq!(rendered, "Worker 1/3 id=P1 price=9.99 run=run-1");
    }

    #[test]
    fn rejects_unknown_variables() {
        let context = PromptContext {
            run_id: "r".to_string(),
            iteration: 1,
            step_id: "s".to_string(),
            sub_agent: None,
            args: BTreeMap::new(),
        }
        .to_value();

        let error = render_template_strict("{{missing.value}}", &context).expect_err("must fail");
        assert!(error.to_string().contains("unknown template variable"));
    }
}
