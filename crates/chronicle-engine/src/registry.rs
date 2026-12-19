use chronicle_sdk::{ActivityHandler, WorkflowDefinition};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Default, Clone)]
pub struct WorkflowRegistry {
    handlers: HashMap<String, Arc<dyn WorkflowDefinition>>,
}

impl WorkflowRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register<W>(&mut self, workflow_type: impl Into<String>, handler: W) -> &mut Self
    where
        W: WorkflowDefinition + 'static,
    {
        self.handlers
            .insert(workflow_type.into(), Arc::new(handler));
        self
    }

    pub fn get(&self, workflow_type: &str) -> Option<Arc<dyn WorkflowDefinition>> {
        self.handlers.get(workflow_type).cloned()
    }

    pub fn types(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.handlers.keys().cloned().collect();
        keys.sort();
        keys
    }
}

#[derive(Default, Clone)]
pub struct ActivityRegistry {
    handlers: HashMap<String, Arc<dyn ActivityHandler>>,
}

impl ActivityRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register<A>(&mut self, activity_type: impl Into<String>, handler: A) -> &mut Self
    where
        A: ActivityHandler + 'static,
    {
        self.handlers
            .insert(activity_type.into(), Arc::new(handler));
        self
    }

    pub fn get(&self, activity_type: &str) -> Option<Arc<dyn ActivityHandler>> {
        self.handlers.get(activity_type).cloned()
    }

    pub fn types(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.handlers.keys().cloned().collect();
        keys.sort();
        keys
    }
}
