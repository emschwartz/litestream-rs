//! The region Go's AWS SDK finds when a replica names none (`docs/decisions/D634.md`).
//!
//! In order: `AWS_REGION`, `AWS_DEFAULT_REGION`, then the `region` of the selected shared-file
//! profile (`AWS_PROFILE`, else `AWS_DEFAULT_PROFILE`, else `default`, in `AWS_CONFIG_FILE` and
//! `AWS_SHARED_CREDENTIALS_FILE` or their files under `~/.aws`). An empty value counts as unset.
//! The instance metadata service is not asked, as Go does not. Go then asks the bucket where it is
//! (`GetBucketLocation`); litestream-rs never sends that request and signs for
//! [`DEFAULT_REGION`], and a wrong guess is reported with the region S3 names
//! ([`crate::classify`]).
//!
//! The caller hands over the environment (the variables and the home directory), so a test never
//! changes the process's own. The profile is read as the credential chain reads it: the same
//! files, by the same rules, and aws-config parses them.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::path::Path;

use aws_types::os_shim_internal::{Env, Fs};

use crate::chain::{PROFILE_VAR, SharedFiles, unnamed_profile_in};
use crate::config::{ConfigError, Region};
use crate::transport::block;

/// Where an ambient region came from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RegionSource {
    /// `AWS_REGION`.
    AwsRegion,
    /// `AWS_DEFAULT_REGION`.
    AwsDefaultRegion,
    /// The `region` key of the selected shared-file profile.
    Profile,
}

impl fmt::Display for RegionSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AwsRegion => "AWS_REGION",
            Self::AwsDefaultRegion => "AWS_DEFAULT_REGION",
            Self::Profile => "the AWS profile",
        })
    }
}

/// The region the environment names, `None` when it names none.
///
/// A shared file that cannot be read or parsed is skipped here: the credential chain refuses the
/// same files at its first resolution, with the file named.
///
/// # Errors
/// [`ConfigError::BadAmbientRegion`] when the value found is not a usable region name.
pub fn ambient_region(
    vars: &dyn Fn(&str) -> Option<String>,
    home: Option<&Path>,
) -> Result<Option<Region>, ConfigError> {
    let set = |name: &str| vars(name).filter(|value| !value.is_empty());
    let found = set("AWS_REGION")
        .map(|value| (value, RegionSource::AwsRegion))
        .or_else(|| set("AWS_DEFAULT_REGION").map(|value| (value, RegionSource::AwsDefaultRegion)))
        .or_else(|| profile_region(vars, home).map(|value| (value, RegionSource::Profile)));
    found
        .map(|(value, source)| {
            Region::new(&value).map_err(|_bad| ConfigError::BadAmbientRegion(source))
        })
        .transpose()
}

/// The selected profile's non-empty `region`.
fn profile_region(vars: &dyn Fn(&str) -> Option<String>, home: Option<&Path>) -> Option<String> {
    let shared = SharedFiles::read_with(vars, home).ok()?;
    let named = vars(PROFILE_VAR).filter(|name| !name.is_empty());
    let fallback = match named {
        Some(_) => None,
        None => Some(Cow::Owned(unnamed_profile_in(vars))),
    };
    let env = match &named {
        Some(name) => Env::from_slice(&[(PROFILE_VAR, name.as_str())]),
        None => Env::from_slice(&[]),
    };
    let files = shared.files(None);
    block(async move {
        let fs = Fs::from_raw_map(HashMap::new());
        let region = aws_config::profile::load(&fs, &env, &files, fallback)
            .await
            .ok()
            .and_then(|profiles| {
                let chosen = profiles.selected_profile();
                profiles
                    .get_profile(chosen)
                    .and_then(|profile| profile.get("region"))
                    .filter(|region| !region.is_empty())
                    .map(str::to_owned)
            });
        Ok(region)
    })
    .ok()
    .flatten()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::path::PathBuf;

    use super::*;

    /// A hermetic environment: variables, and a home directory whose `.aws` holds the given
    /// files.
    struct World {
        vars: HashMap<String, String>,
        home: tempfile::TempDir,
    }

    impl World {
        fn new(vars: &[(&str, &str)]) -> Self {
            Self {
                vars: vars
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect(),
                home: tempfile::tempdir().expect("tempdir"),
            }
        }

        fn file(self, name: &str, text: &str) -> Self {
            let dir = self.home.path().join(".aws");
            fs::create_dir_all(&dir).expect("mkdir");
            fs::write(dir.join(name), text).expect("write");
            self
        }

        fn at(mut self, var: &str, name: &str, text: &str) -> Self {
            let path: PathBuf = self.home.path().join(name);
            fs::write(&path, text).expect("write");
            self.vars.insert(var.to_owned(), path.display().to_string());
            self
        }

        fn region(&self) -> Result<Option<String>, ConfigError> {
            let vars = |name: &str| self.vars.get(name).cloned();
            ambient_region(&vars, Some(self.home.path()))
                .map(|region| region.map(|r| r.as_str().to_owned()))
        }
    }

    fn some(name: &str) -> Result<Option<String>, ConfigError> {
        Ok(Some(name.to_owned()))
    }

    #[test]
    fn nothing_set_names_no_region() {
        assert_eq!(World::new(&[]).region(), Ok(None));
    }

    #[test]
    fn aws_region_beats_aws_default_region_and_the_profile() {
        let world = World::new(&[
            ("AWS_REGION", "eu-west-1"),
            ("AWS_DEFAULT_REGION", "us-west-2"),
        ])
        .file("config", "[default]\nregion = ca-central-1\n");
        assert_eq!(world.region(), some("eu-west-1"));
    }

    #[test]
    fn aws_default_region_beats_the_profile() {
        let world = World::new(&[("AWS_DEFAULT_REGION", "us-west-2")])
            .file("config", "[default]\nregion = ca-central-1\n");
        assert_eq!(world.region(), some("us-west-2"));
    }

    #[test]
    fn empty_variables_are_unset() {
        let world = World::new(&[("AWS_REGION", ""), ("AWS_DEFAULT_REGION", "")])
            .file("config", "[default]\nregion = ca-central-1\n");
        assert_eq!(world.region(), some("ca-central-1"));
        assert_eq!(
            World::new(&[("AWS_REGION", ""), ("AWS_DEFAULT_REGION", "us-west-2")]).region(),
            some("us-west-2")
        );
    }

    #[test]
    fn the_default_profile_in_the_config_file_names_a_region() {
        let world = World::new(&[]).file("config", "[default]\nregion = ca-central-1\n");
        assert_eq!(world.region(), some("ca-central-1"));
    }

    #[test]
    fn the_credentials_file_may_hold_the_region_too() {
        let world = World::new(&[]).file("credentials", "[default]\nregion = ap-south-1\n");
        assert_eq!(world.region(), some("ap-south-1"));
    }

    #[test]
    fn aws_profile_selects_the_profile() {
        let text =
            "[default]\nregion = ca-central-1\n[profile selected]\nregion = ap-southeast-2\n";
        let world = World::new(&[("AWS_PROFILE", "selected")]).file("config", text);
        assert_eq!(world.region(), some("ap-southeast-2"));
    }

    /// Go reads `AWS_DEFAULT_PROFILE` when `AWS_PROFILE` is unset or empty (D620).
    #[test]
    fn aws_default_profile_selects_it_when_aws_profile_is_empty() {
        let text = "[default]\nregion = ca-central-1\n[profile other]\nregion = sa-east-1\n";
        let world = World::new(&[("AWS_PROFILE", ""), ("AWS_DEFAULT_PROFILE", "other")])
            .file("config", text);
        assert_eq!(world.region(), some("sa-east-1"));
    }

    #[test]
    fn a_profile_without_a_region_or_with_an_empty_one_names_none() {
        let world =
            World::new(&[("AWS_PROFILE", "p")]).file("config", "[profile p]\noutput = json\n");
        assert_eq!(world.region(), Ok(None));
        let world = World::new(&[]).file("config", "[default]\nregion =\n");
        assert_eq!(world.region(), Ok(None));
    }

    #[test]
    fn a_profile_that_is_not_there_names_none() {
        let world = World::new(&[("AWS_PROFILE", "nope")])
            .file("config", "[default]\nregion = us-west-2\n");
        assert_eq!(world.region(), Ok(None));
    }

    #[test]
    fn the_file_variables_move_the_files() {
        let world = World::new(&[])
            .file("config", "[default]\nregion = ca-central-1\n")
            .at(
                "AWS_CONFIG_FILE",
                "elsewhere",
                "[default]\nregion = me-south-1\n",
            );
        assert_eq!(world.region(), some("me-south-1"));
        let world = World::new(&[("AWS_CONFIG_FILE", "")])
            .file("config", "[default]\nregion = ca-central-1\n");
        assert_eq!(world.region(), some("ca-central-1"));
    }

    /// The credential chain refuses a file that does not parse, naming it; the region lookup
    /// does not say it twice.
    #[test]
    fn an_unparsable_file_names_no_region() {
        let world = World::new(&[]).file("config", "[default\nregion = ca-central-1\n");
        assert_eq!(world.region(), Ok(None));
    }

    #[test]
    fn a_region_a_signature_cannot_carry_is_refused_with_its_source() {
        assert_eq!(
            World::new(&[("AWS_REGION", "eu west")]).region(),
            Err(ConfigError::BadAmbientRegion(RegionSource::AwsRegion))
        );
        assert_eq!(
            World::new(&[("AWS_DEFAULT_REGION", "a/b")]).region(),
            Err(ConfigError::BadAmbientRegion(
                RegionSource::AwsDefaultRegion
            ))
        );
        let world = World::new(&[]).file("config", "[default]\nregion = us east\n");
        assert_eq!(
            world.region(),
            Err(ConfigError::BadAmbientRegion(RegionSource::Profile))
        );
    }
}
