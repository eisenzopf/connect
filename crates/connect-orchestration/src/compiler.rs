//! Static dispatch tables compiled from the versioned Connect orchestration model.
use crate::ValueType;

#[derive(Debug)]
pub struct Model {
    pub(crate) regions: &'static [Region],
    pub(crate) events: &'static [EventDef],
}

#[derive(Debug)]
pub(crate) struct Region {
    pub name: &'static str,
    pub initial: &'static str,
    pub states: &'static [&'static str],
}

#[derive(Debug)]
pub(crate) struct EventDef {
    pub name: &'static str,
    pub fields: &'static [Field],
    pub rows: &'static [Transition],
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Field {
    pub name: &'static str,
    pub ty: ValueType,
}

#[derive(Debug)]
pub(crate) struct Transition {
    pub id: &'static str,
    pub from: &'static [Source],
    pub assign: &'static [Assignment],
    pub guards: &'static [Guard],
    pub emit: &'static [Effect],
}

#[derive(Debug)]
pub(crate) struct Source {
    pub region: &'static str,
    pub states: &'static [&'static str],
}

#[derive(Debug)]
pub(crate) struct Assignment {
    pub region: &'static str,
    pub state: &'static str,
}

#[derive(Debug)]
pub(crate) struct Guard {
    pub name: &'static str,
    pub op: Operator,
    pub left: Operand,
    pub right: Option<Operand>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Operand {
    Fact(Field),
    Event(Field),
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Operator {
    True,
    Eq,
    SetEq,
    Lt,
    Ge,
}

include!(concat!(env!("OUT_DIR"), "/model.rs"));

/// The checked-in chart compiled into this library.
pub const fn production_model() -> &'static Model {
    &MODEL
}
