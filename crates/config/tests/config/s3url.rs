//! The one `s3://` URL parser (`S3Url`, `s3_config`) on its own: the documented form,
//! the defaults, every refusal, the overrides' precedence, and no secret in a problem.
//! The daemon's mapping of a `url:` key (`map`) and the command line's `--replica`
//! (`lsr-cli`'s args tests) both run through it.

use std::path::PathBuf;

use lsr_config::{Env, ReplicaProblem, S3Overrides, S3Url, s3_config};
use lsr_store_s3::{ConfigError, PartSize, Provider, RegionSource, S3Config, UrlStyle};

/// An environment that is the test's own: the variables it lists and a home directory, never
/// the process's, so a developer's `AWS_REGION` or `~/.aws/config` cannot change an answer.
#[derive(Default)]
struct World {
    vars: Vec<(&'static str, &'static str)>,
    home: Option<PathBuf>,
}

impl Env for World {
    fn var(&self, name: &str) -> Option<String> {
        let (_, value) = self.vars.iter().find(|(key, _)| *key == name)?;
        Some((*value).to_owned())
    }
    fn pid(&self) -> u32 {
        4242
    }
    fn home_dir(&self) -> Option<PathBuf> {
        self.home.clone()
    }
    fn current_dir(&self) -> Option<PathBuf> {
        None
    }
}

/// No variable and no home: nothing in the environment names a region.
const QUIET: fn() -> World = World::default;

fn read(text: &str) -> Result<S3Config, ReplicaProblem> {
    s3_config(Some(S3Url::parse(text)?), &S3Overrides::default(), &QUIET())
}

#[test]
fn reads_the_documented_form() {
    let config = read(
        "s3://my-bucket/db/one?endpoint=http%3A%2F%2Flocalhost%3A9000&region=eu-west-1&partSize=8388608",
    )
    .unwrap();
    assert_eq!(config.bucket().as_str(), "my-bucket");
    assert_eq!(config.prefix().as_str(), "db/one");
    assert_eq!(config.region().as_str(), "eu-west-1");
    assert_eq!(config.provider(), Provider::Minio);
    assert_eq!(config.style(), UrlStyle::Path);
    assert_eq!(config.part_size().get(), 8_388_608);
}

#[test]
fn a_bare_url_is_aws_in_virtual_host_style() {
    let config = read("s3://b/p").unwrap();
    assert_eq!(
        config.endpoint().url().as_str(),
        "https://s3.us-east-1.amazonaws.com/"
    );
    assert_eq!(config.provider(), Provider::Aws);
    assert_eq!(config.style(), UrlStyle::VirtualHost);
    assert_eq!(config.part_size(), PartSize::MIN);
    let tigris = read("s3://b/p?endpoint=https%3A%2F%2Ffly.storage.tigris.dev").unwrap();
    assert_eq!(tigris.provider(), Provider::Tigris);
    assert_eq!(tigris.part_size(), PartSize::TIGRIS);
}

/// Go cleans the URL's path (`path.Clean`) and trims one leading slash, so `s3://b/` has an empty
/// path and its keys start with a slash. `s3://b` cleans to `.`, which is a different prefix (its
/// keys are `./0000/<file>`) that the `url` type cannot carry, so it is refused, not read as the bare bucket.
#[test]
fn a_bucket_with_no_path_is_a_replica_at_the_root_of_the_bucket() {
    for text in ["s3://b/", "s3://b/.", "s3://b//", "s3://b/a/.."] {
        let config = read(text).unwrap();
        assert_eq!(config.bucket().as_str(), "b", "{text}");
        assert_eq!(config.prefix().as_str(), "", "{text}");
    }
    let url = S3Url::parse("s3://b/p").unwrap();
    let over = S3Overrides {
        path: Some(""),
        ..S3Overrides::default()
    };
    assert_eq!(
        s3_config(Some(url), &over, &QUIET())
            .unwrap()
            .prefix()
            .as_str(),
        "p",
        "an empty override counts as unset"
    );
    let bucket_only = S3Overrides {
        bucket: Some("b"),
        ..S3Overrides::default()
    };
    assert_eq!(
        s3_config(None, &bucket_only, &QUIET())
            .unwrap()
            .prefix()
            .as_str(),
        ""
    );
}

#[test]
fn each_bad_shape_is_refused() {
    let s3 = ReplicaProblem::S3;
    let cases = [
        ("not a url", ReplicaProblem::BadUrl),
        ("s3:///p", ReplicaProblem::BucketRequired),
        ("s3://b", ReplicaProblem::NoSlashAfterBucket),
        (
            "s3://b?region=eu-west-1",
            ReplicaProblem::NoSlashAfterBucket,
        ),
        ("s3://b/a%0Ab", s3(ConfigError::BadPrefix)),
        ("s3://b%20c/p", s3(ConfigError::BadBucket)),
        (
            "s3://b/p?partSize=1024",
            s3(ConfigError::PartSizeTooSmall { bytes: 1024 }),
        ),
        (
            "s3://b/p?partSize=big",
            ReplicaProblem::QueryNotNumber {
                name: "partSize".to_owned(),
            },
        ),
        (
            "s3://b/p?skipVerify=true",
            ReplicaProblem::QueryNotInV1 {
                name: "skipVerify".to_owned(),
                why: "litestream-rs always verifies TLS certificates",
            },
        ),
        (
            "s3://b/p?forcePathstyle=true",
            ReplicaProblem::QueryUnknown {
                name: "forcePathstyle".to_owned(),
            },
        ),
        ("s3://user:pw@b/p", ReplicaProblem::UserInfo),
        (
            "s3://arn:aws:s3:us-east-1:123:accesspoint/ap/db",
            ReplicaProblem::AccessPoint,
        ),
        (
            "s3://b.nyc3.digitaloceanspaces.com/p",
            ReplicaProblem::ProviderHost {
                provider: "DigitalOcean Spaces",
            },
        ),
    ];
    for (text, want) in cases {
        assert_eq!(read(text), Err(want), "{text}");
    }
}

/// Go's precedence: a set override wins over the URL's host and query; an empty one
/// counts as unset; an endpoint given either way turns path style on unless it is set.
#[test]
fn overrides_win_over_the_url() {
    let url = S3Url::parse("s3://b/p?region=us-west-2&endpoint=http://a:1").unwrap();
    let over = S3Overrides {
        region: Some("eu-west-1"),
        endpoint: Some("fly.storage.tigris.dev"),
        path: Some(""),
        ..S3Overrides::default()
    };
    let config = s3_config(Some(url), &over, &QUIET()).unwrap();
    assert_eq!(config.region().as_str(), "eu-west-1");
    assert_eq!(
        config.endpoint().url().as_str(),
        "https://fly.storage.tigris.dev/"
    );
    assert_eq!(config.prefix().as_str(), "p");
    assert_eq!(config.style(), UrlStyle::Path);
    let set = S3Overrides {
        force_path_style: Some(false),
        ..over
    };
    let url = S3Url::parse("s3://b/p?endpoint=http://a:1").unwrap();
    let config = s3_config(Some(url), &set, &QUIET()).unwrap();
    assert_eq!(config.style(), UrlStyle::VirtualHost);
    let none = s3_config(None, &S3Overrides::default(), &QUIET());
    assert_eq!(none, Err(ReplicaProblem::BucketRequired));
}

#[test]
fn no_problem_shows_the_url_s_secrets() {
    let canary = "hunter2-canary";
    for text in [
        format!("s3://user:{canary}@bucket/p"),
        format!("s3://bucket/p?x={canary}"),
        format!("s3://bucket/p?partSize={canary}"),
    ] {
        let refused = S3Url::parse(&text).unwrap_err();
        let shown = format!("{refused:?} {refused}");
        assert!(!shown.contains(canary), "{shown}");
    }
}

fn with(vars: &[(&'static str, &'static str)], text: &str) -> Result<S3Config, ReplicaProblem> {
    let env = World {
        vars: vars.to_vec(),
        home: None,
    };
    s3_config(Some(S3Url::parse(text)?), &S3Overrides::default(), &env)
}

fn region_of(vars: &[(&'static str, &'static str)], text: &str) -> String {
    with(vars, text).unwrap().region().as_str().to_owned()
}

/// Go v0.5.21 takes an AWS bucket's region from the replica, then `AWS_REGION`, then
/// `AWS_DEFAULT_REGION`, then the profile, then (for Go, a bucket lookup; here) us-east-1.
#[test]
fn an_aws_bucket_takes_the_environment_s_region_in_go_s_order() {
    let both = [
        ("AWS_REGION", "eu-west-1"),
        ("AWS_DEFAULT_REGION", "us-west-2"),
    ];
    assert_eq!(region_of(&both, "s3://b/p"), "eu-west-1");
    assert_eq!(region_of(&both[1..], "s3://b/p"), "us-west-2");
    assert_eq!(region_of(&[], "s3://b/p"), "us-east-1");
    // The URL's region wins, however it is spelled.
    assert_eq!(region_of(&both, "s3://b/p?region=ap-south-1"), "ap-south-1");
    assert_eq!(
        region_of(&both, "s3://b.s3.sa-east-1.amazonaws.com/p"),
        "sa-east-1"
    );
    // An AWS host with no region in it asks the environment.
    assert_eq!(region_of(&both, "s3://b.s3.amazonaws.com/p"), "eu-west-1");
}

#[test]
fn the_region_from_the_environment_signs_and_addresses_the_request() {
    let config = with(&[("AWS_REGION", "eu-west-1")], "s3://b/p").unwrap();
    assert_eq!(
        config.endpoint().url().as_str(),
        "https://s3.eu-west-1.amazonaws.com/"
    );
    assert_eq!(config.provider(), Provider::Aws);
}

#[test]
fn an_override_beats_the_environment() {
    let env = World {
        vars: vec![("AWS_REGION", "eu-west-1")],
        home: None,
    };
    let over = S3Overrides {
        region: Some("ap-south-1"),
        bucket: Some("b"),
        ..S3Overrides::default()
    };
    let config = s3_config(None, &over, &env).unwrap();
    assert_eq!(config.region().as_str(), "ap-south-1");
    // Empty is unset, as in Go: the environment answers.
    let empty = S3Overrides {
        region: Some(""),
        ..over
    };
    assert_eq!(
        s3_config(None, &empty, &env).unwrap().region().as_str(),
        "eu-west-1"
    );
}

#[test]
fn empty_variables_are_unset() {
    let env = [("AWS_REGION", ""), ("AWS_DEFAULT_REGION", "")];
    assert_eq!(region_of(&env, "s3://b/p"), "us-east-1");
    let env = [("AWS_REGION", ""), ("AWS_DEFAULT_REGION", "us-west-2")];
    assert_eq!(region_of(&env, "s3://b/p"), "us-west-2");
}

/// Go signs for us-east-1 whenever the replica has a custom endpoint, whatever the environment
/// says: R2, MinIO and Tigris never see the AWS region.
#[test]
fn a_custom_endpoint_ignores_the_environment() {
    let env = [
        ("AWS_REGION", "eu-west-1"),
        ("AWS_DEFAULT_REGION", "us-west-2"),
    ];
    for text in [
        "s3://b/p?endpoint=https://acct.r2.cloudflarestorage.com",
        "s3://b/p?endpoint=fly.storage.tigris.dev",
        "s3://b/p?endpoint=http://localhost:9000",
        "s3://b.localhost:9000/p",
    ] {
        assert_eq!(region_of(&env, text), "us-east-1", "{text}");
    }
    let over = S3Overrides {
        bucket: Some("b"),
        endpoint: Some("fly.storage.tigris.dev"),
        ..S3Overrides::default()
    };
    let world = World {
        vars: env.to_vec(),
        home: None,
    };
    assert_eq!(
        s3_config(None, &over, &world).unwrap().region().as_str(),
        "us-east-1"
    );
}

#[test]
fn the_profile_names_the_region_after_the_variables() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join(".aws")).unwrap();
    std::fs::write(
        dir.path().join(".aws/config"),
        "[default]\nregion = ca-central-1\n[profile named]\nregion = ap-southeast-2\n",
    )
    .unwrap();
    let read = |vars: &[(&'static str, &'static str)]| {
        let env = World {
            vars: vars.to_vec(),
            home: Some(dir.path().to_owned()),
        };
        let url = S3Url::parse("s3://b/p").unwrap();
        let config = s3_config(Some(url), &S3Overrides::default(), &env).unwrap();
        config.region().as_str().to_owned()
    };
    assert_eq!(read(&[]), "ca-central-1");
    assert_eq!(read(&[("AWS_PROFILE", "named")]), "ap-southeast-2");
    assert_eq!(read(&[("AWS_DEFAULT_REGION", "us-west-2")]), "us-west-2");
    assert_eq!(
        read(&[("AWS_REGION", "eu-west-1"), ("AWS_PROFILE", "named")]),
        "eu-west-1"
    );
}

#[test]
fn a_region_from_the_environment_that_cannot_sign_is_refused_with_its_source() {
    assert_eq!(
        with(&[("AWS_REGION", "eu west")], "s3://b/p"),
        Err(ReplicaProblem::S3(ConfigError::BadAmbientRegion(
            RegionSource::AwsRegion
        )))
    );
    // A region the replica names is never looked up against the environment.
    with(&[("AWS_REGION", "eu west")], "s3://b/p?region=eu-west-1").unwrap();
}
