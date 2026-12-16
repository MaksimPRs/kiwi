//! Reusable validation building blocks.
//!
//! Validation lives beside the values it validates, in the `validation` submodule of
//! the owning domain (`config::validation`, `cluster::validation`). The traits here are
//! the only shared mechanism:
//!
//! * [`Validate`] checks a value that is valid on its own.
//! * [`ValidateWith`] checks a value that is valid relative to a context.
//!
//! [`Unvalidated`] and [`Valid`] turn a successful check into a value-level proof.
//! Context-dependent validation does not use a bare `Valid<T>`: the proof would not
//! remember which context it was checked against. Such operations validate into a plan
//! instead (for example `cluster::ConfigurationPlan`), which business code can apply
//! without repeating the checks.

use std::ops::Deref;

/// Validates a value that needs no external context.
pub trait Validate {
    type Error;

    fn validate(&self) -> Result<(), Self::Error>;
}

/// Validates a value against a context.
///
/// Contexts may be tuples when an operation depends on more than one value.
pub trait ValidateWith<C> {
    type Error;

    fn validate_with(&self, context: &C) -> Result<(), Self::Error>;
}

/// A value that has not been validated yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unvalidated<T>(T);

/// A value that successfully passed its validation.
///
/// The inner value is private, so the only ways to obtain a `Valid<T>` are
/// [`Unvalidated::validate`] and [`Unvalidated::validate_with`]. Read access is
/// available through [`Deref`]; there is deliberately no mutable access, because
/// mutating the value would invalidate the proof.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Valid<T>(T);

impl<T> Unvalidated<T> {
    pub fn new(value: T) -> Self {
        Self(value)
    }

    pub fn into_inner(self) -> T {
        self.0
    }

    /// Validates a self-contained value.
    pub fn validate(self) -> Result<Valid<T>, <T as Validate>::Error>
    where
        T: Validate,
    {
        self.0.validate()?;
        Ok(Valid(self.0))
    }

    /// Validates a value against a context.
    ///
    /// Prefer a plan over a bare `Valid<T>` when the result must later be applied to
    /// the same context: `Valid<T>` only proves the check happened, not that it
    /// happened against the context the caller is about to use.
    pub fn validate_with<C>(self, context: &C) -> Result<Valid<T>, <T as ValidateWith<C>>::Error>
    where
        T: ValidateWith<C>,
    {
        self.0.validate_with(context)?;
        Ok(Valid(self.0))
    }
}

impl<T> Valid<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for Valid<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> AsRef<T> for Valid<T> {
    fn as_ref(&self) -> &T {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    struct Count(u32);

    impl Validate for Count {
        type Error = &'static str;

        fn validate(&self) -> Result<(), Self::Error> {
            if self.0 > 0 {
                Ok(())
            } else {
                Err("count must be positive")
            }
        }
    }

    impl ValidateWith<u32> for Count {
        type Error = &'static str;

        fn validate_with(&self, context: &u32) -> Result<(), Self::Error> {
            if self.0 > *context {
                Ok(())
            } else {
                Err("count must exceed the limit")
            }
        }
    }

    #[test]
    fn unvalidated_value_becomes_valid_only_after_a_successful_check() {
        let valid = Unvalidated::new(Count(1)).validate().unwrap();
        assert_eq!(valid.into_inner(), Count(1));
        assert!(Unvalidated::new(Count(0)).validate().is_err());
    }

    #[test]
    fn context_validation_uses_the_supplied_context() {
        let valid = Unvalidated::new(Count(3)).validate_with(&2).unwrap();
        assert_eq!(valid.into_inner(), Count(3));
        assert!(Unvalidated::new(Count(2)).validate_with(&2).is_err());
    }
}
