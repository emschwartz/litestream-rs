//! A replica with no path inside the bucket (`s3://bucket`), as under Go: every key starts
//! with a slash (`/0000/<file>.ltx`), and no layer may collapse it, encode it or drop it.

use crate::common;
use crate::rig;

#[cfg(test)]
mod cases {
    use super::common::*;
    use super::rig::*;
    use lsr_core::conformance::block_on;
    use lsr_core::{FileKey, Level, ObjectStore, PageLimit, ReadLen, Upload, WriteMode};
    use lsr_ltx::Timestamp;
    use lsr_store_s3::{Shape, UrlStyle, object_key};

    mod conformance {
        use super::*;

        lsr_core::conformance_suite!(bare);
    }

    const PART: usize = 5 * 1024 * 1024;

    fn bare() -> FakeHarness {
        FakeHarness::with_config(bare_config())
    }

    fn name(k: &FileKey) -> String {
        k.file_name()
    }

    fn write_all(h: &FakeHarness, k: &FileKey, bytes: &[u8]) {
        block_on(async {
            let mut up = h
                .store
                .begin_upload(k, Timestamp::from_unix_millis(5), WriteMode::Replace)
                .await
                .unwrap();
            up.write(bytes).await.unwrap();
            up.commit().await.unwrap();
        });
    }

    #[test]
    fn a_bare_prefix_is_valid_and_keys_start_with_a_slash() {
        let config = bare_config();
        assert_eq!(config.prefix().as_str(), "");
        assert_eq!(
            object_key(config.prefix(), &key(0, 1, 1)),
            "/0000/0000000000000001-0000000000000001.ltx"
        );
    }

    #[test]
    fn the_fake_holds_exactly_go_s_keys() {
        let h = bare();
        write_all(&h, &key(0, 1, 1), b"zero");
        write_all(&h, &key(1, 1, 4), b"one");
        write_all(&h, &key(9, 5, 5), b"nine");
        assert_eq!(
            h.wire.inner().keys(),
            [
                "/0000/0000000000000001-0000000000000001.ltx",
                "/0001/0000000000000001-0000000000000004.ltx",
                "/0009/0000000000000005-0000000000000005.ltx",
            ]
        );
    }

    #[test]
    fn put_get_and_ranged_get_round_trip() {
        let h = bare();
        let k = key(0, 1, 1);
        write_all(&h, &k, b"abcdefghij");
        assert_eq!(
            block_on(h.store.read(&k, 0, ReadLen::new(10).unwrap())).unwrap(),
            b"abcdefghij"
        );
        assert_eq!(
            block_on(h.store.read(&k, 3, ReadLen::new(4).unwrap())).unwrap(),
            b"defg"
        );
        assert_eq!(
            h.wire.inner().body_of(&format!("/0000/{}", name(&k))),
            Some(b"abcdefghij".to_vec())
        );
    }

    #[test]
    fn listing_one_level_and_every_level_finds_the_files() {
        let h = bare();
        write_all(&h, &key(0, 1, 1), b"a");
        write_all(&h, &key(0, 2, 2), b"b");
        write_all(&h, &key(2, 1, 2), b"c");
        let level = |l: Level| block_on(h.store.list(l, None, PageLimit::MAX)).unwrap();
        assert_eq!(level(Level::ZERO).files.len(), 2);
        let all: usize = Level::ALL.into_iter().map(|l| level(l).files.len()).sum();
        assert_eq!(all, 3);
        assert_eq!(level(Level::new(2).unwrap()).files.len(), 1);
        assert_eq!(level(Level::new(1).unwrap()).files.len(), 0);
        assert!(level(Level::ZERO).skipped == 0);
    }

    #[test]
    fn a_batch_delete_removes_the_slash_keys() {
        let h = bare();
        let keys = [key(0, 1, 1), key(0, 2, 2), key(1, 1, 2)];
        for k in &keys {
            write_all(&h, k, b"x");
        }
        h.wire.inner().put_raw("/notes.txt", b"stay".to_vec(), &[]);
        block_on(h.store.delete(&keys)).unwrap();
        assert_eq!(h.wire.inner().keys(), ["/notes.txt"]);
        assert_eq!(count(&h.wire, Shape::DeleteObjects), 1);
    }

    #[test]
    fn a_multipart_upload_starts_parts_completes_and_aborts_on_slash_keys() {
        let h = bare();
        let k = key(0, 1, 1);
        let bytes: Vec<u8> = (0..=250).cycle().take(PART + 7).collect();
        write_all(&h, &k, &bytes);
        assert_eq!(count(&h.wire, Shape::CreateMultipart), 1);
        assert_eq!(count(&h.wire, Shape::Complete), 1);
        assert_eq!(h.wire.inner().keys(), [format!("/0000/{}", name(&k))]);
        assert_eq!(
            h.wire.inner().size_of(&format!("/0000/{}", name(&k))),
            Some(bytes.len())
        );

        let aborted = key(0, 2, 2);
        block_on(async {
            let mut up = h
                .store
                .begin_upload(&aborted, Timestamp::from_unix_millis(5), WriteMode::Replace)
                .await
                .unwrap();
            up.write(&bytes).await.unwrap();
            assert_eq!(h.wire.inner().open_uploads(), 1);
            up.abort().await.unwrap();
        });
        assert_eq!(count(&h.wire, Shape::Abort), 1);
        assert_eq!(h.wire.inner().open_uploads(), 0);
        assert_eq!(h.wire.inner().keys(), [format!("/0000/{}", name(&k))]);
    }

    /// The orphan sweep lists the bucket's open uploads and keeps the ones whose key is
    /// `/<level>/<file>`; a key without the leading slash is not ours.
    #[test]
    fn the_orphan_listing_finds_the_slash_keys_and_only_those() {
        let h = bare();
        block_on(async {
            let mut up = h
                .store
                .begin_upload(
                    &key(0, 1, 1),
                    Timestamp::from_unix_millis(5),
                    WriteMode::Replace,
                )
                .await
                .unwrap();
            up.write(&vec![7; PART]).await.unwrap();
        });
        let builder = lsr_store_s3::RequestBuilder::new(&bare_config(), &credentials()).unwrap();
        let clock = lsr_core::FakeClock::new(now());
        for foreign in ["/notes.ltx", "0000/0000000000000002-0000000000000002.ltx"] {
            block_on(lsr_store_s3::abandon_upload(
                &*h.wire,
                &builder,
                &clock,
                foreign,
                vec![7; PART],
            ))
            .unwrap();
        }
        assert_eq!(h.wire.inner().open_uploads(), 3);
        let next = lsr_store_s3::S3Store::with_transport(
            bare_config(),
            credentials(),
            Shared(std::sync::Arc::clone(&h.wire)),
            lsr_core::FakeClock::new(now()),
        )
        .unwrap();
        assert_eq!(block_on(next.remove_scratch()), Ok(1));
        assert_eq!(h.wire.inner().open_uploads(), 2, "the foreign uploads stay");
    }

    /// Where the bare bucket's keys start, from what is already in it (docs/decisions/D376.md).
    mod layout {
        use super::*;
        use lsr_core::{Denied, RootLayout, RootRefusal, StoreError};
        use lsr_store_s3::Fault;

        /// An object of the replica under `dir` (`"/"`, `""` or `"./"`), written behind the store's back.
        fn plant(h: &FakeHarness, dir: &str, k: &FileKey) {
            let object = format!("{dir}{:04x}/{}", k.level().get(), name(k));
            h.wire.inner().put_raw(&object, b"old".to_vec(), &[]);
        }

        fn listed(h: &FakeHarness, level: Level) -> Result<usize, StoreError> {
            block_on(h.store.list(level, None, PageLimit::MAX)).map(|l| l.files.len())
        }

        fn denied_list() -> Fault {
            Fault::Status {
                on: Shape::List,
                status: 403,
                code: Some("AccessDenied"),
                retry_after: None,
            }
        }

        #[test]
        fn a_replica_under_0000_is_read_and_continued_where_it_is() {
            let h = bare();
            plant(&h, "", &key(0, 1, 1));
            assert_eq!(listed(&h, Level::ZERO), Ok(1));
            write_all(&h, &key(0, 2, 2), b"new");
            assert_eq!(
                h.wire.inner().keys(),
                [
                    format!("0000/{}", name(&key(0, 1, 1))),
                    format!("0000/{}", name(&key(0, 2, 2))),
                ]
            );
        }

        #[test]
        fn a_replica_under_slash_0000_stays_there() {
            let h = bare();
            plant(&h, "/", &key(0, 1, 1));
            assert_eq!(listed(&h, Level::ZERO), Ok(1));
            write_all(&h, &key(0, 2, 2), b"new");
            assert!(
                h.wire
                    .inner()
                    .keys()
                    .iter()
                    .all(|k| k.starts_with("/0000/"))
            );
        }

        #[test]
        fn an_empty_bucket_gets_slash_0000_after_one_look_at_each_layout() {
            let h = bare();
            write_all(&h, &key(0, 1, 1), b"a");
            write_all(&h, &key(0, 2, 2), b"b");
            assert_eq!(listed(&h, Level::ZERO), Ok(2));
            assert!(
                h.wire
                    .inner()
                    .keys()
                    .iter()
                    .all(|k| k.starts_with("/0000/"))
            );
            // Three looks at the first request, none after it; the listing above is the fourth.
            assert_eq!(count(&h.wire, Shape::List), 4);
        }

        /// A replica no request can name, alone or beside another, is refused for a listing (a
        /// start), a read (a restore) and a write, and nothing is written.
        #[test]
        fn a_replica_under_the_dot_folder_or_two_layouts_is_refused() {
            for (dirs, why) in [
                (&["./"][..], RootRefusal::Dot),
                (&["/", ""], RootRefusal::SlashAndClean),
                (&["/", "./"], RootRefusal::SlashAndDot),
                (&["", "./"], RootRefusal::CleanAndDot),
                (&["/", "", "./"], RootRefusal::All),
            ] {
                let h = bare();
                for dir in dirs {
                    plant(&h, dir, &key(1, 1, 4));
                }
                let before = h.wire.inner().keys();
                let refused = StoreError::RootRefused { why };
                assert_eq!(listed(&h, Level::ZERO), Err(refused.clone()));
                // Exactly the three looks, with nothing after them.
                assert_eq!(count(&h.wire, Shape::List), 3, "{why:?}");
                let read = block_on(h.store.read(&key(1, 1, 4), 0, ReadLen::new(3).unwrap()));
                assert_eq!(read, Err(refused.clone()));
                let wrote = block_on(async {
                    let at = Timestamp::from_unix_millis(5);
                    let mut up = h
                        .store
                        .begin_upload(&key(0, 1, 1), at, WriteMode::Replace)
                        .await?;
                    up.write(b"new").await?;
                    up.commit().await
                });
                assert_eq!(wrote.unwrap_err(), refused);
                assert_eq!(count(&h.wire, Shape::Put), 0, "{why:?}");
                assert_eq!(h.wire.inner().keys(), before, "{why:?}");
            }
        }

        /// Only an LTX name counts under `./0000/` too, and a stray there hides no replica.
        #[test]
        fn a_stray_under_the_dot_folder_is_no_replica_and_hides_none() {
            let h = bare();
            stray(&h, "./0000/!readme.txt");
            stray(&h, "./notes.txt");
            write_all(&h, &key(0, 1, 1), b"a");
            let new = format!("/0000/{}", name(&key(0, 1, 1)));
            assert!(h.wire.inner().keys().contains(&new));
            // Three looks, and the ten level folders of the layout with the stray.
            assert_eq!(count(&h.wire, Shape::List), 13);

            let h = bare();
            stray(&h, "./0000/!readme.txt");
            plant(&h, "./", &key(0, 1, 1));
            let why = RootRefusal::Dot;
            assert_eq!(
                listed(&h, Level::ZERO),
                Err(StoreError::RootRefused { why })
            );
        }

        fn refused_list(status: u16, code: &'static str) -> Fault {
            Fault::Status {
                on: Shape::List,
                status,
                code: Some(code),
                retry_after: None,
            }
        }

        fn pass_lists(h: &FakeHarness, lists: usize) {
            for _ in 0..lists {
                h.wire.push(Fault::Pass { on: Shape::List });
            }
        }

        const NO_DOT_NAMES: &str = "XMinioInvalidResourceName";

        /// MinIO takes no listing prefix with a `.` segment and holds no key with one, so its
        /// answer to the look at `./0000/` means no replica is there.
        #[test]
        fn a_provider_that_takes_no_dot_names_has_no_replica_under_the_dot_folder() {
            for dir in ["", "/"] {
                let h = bare();
                plant(&h, dir, &key(0, 1, 1));
                pass_lists(&h, 2);
                h.wire.push(refused_list(400, NO_DOT_NAMES));
                assert_eq!(listed(&h, Level::ZERO), Ok(1), "{dir:?}");
                write_all(&h, &key(0, 2, 2), b"new");
                let new = format!("{dir}0000/{}", name(&key(0, 2, 2)));
                assert!(h.wire.inner().keys().contains(&new), "{dir:?}");
                // Three looks and the listing.
                assert_eq!(count(&h.wire, Shape::List), 4, "{dir:?}");
            }
        }

        const DROPS_SLASH: StoreError = StoreError::RootRefused {
            why: RootRefusal::DropsSlash,
        };

        fn minio() -> FakeHarness {
            let h = bare();
            h.wire.inner().name_like_minio();
            h
        }

        /// In a bucket with no replica that answer is refused, whatever asks first: the server
        /// would store `/0000/<file>` as `0000/<file>`. Three listings in all, however many
        /// requests follow, nothing else sent and nothing stored; a restart refuses again.
        #[test]
        fn an_empty_bucket_on_a_server_that_drops_the_slash_is_refused_before_any_write() {
            type Ask = fn(&FakeHarness) -> Option<StoreError>;
            let asks: [Ask; 5] = [
                |h| put_through(&h.store, &key(0, 1, 1), b"new").err(),
                |h| listed(h, Level::ZERO).err(),
                |h| block_on(h.store.read(&key(0, 1, 1), 0, ReadLen::CHUNK)).err(),
                |h| block_on(h.store.delete(&[key(0, 1, 1)])).err(),
                |h| block_on(h.store.remove_scratch()).err(),
            ];
            for first in asks {
                let h = minio();
                stray(&h, "notes.txt");
                assert_eq!(first(&h), Some(DROPS_SLASH));
                for ask in asks {
                    assert_eq!(ask(&h), Some(DROPS_SLASH));
                }
                assert_eq!(shapes(&h.wire), [Some(Shape::List); 3]);
                assert_eq!(h.wire.inner().keys(), ["notes.txt"]);
                let next = lsr_store_s3::S3Store::with_transport(
                    bare_config(),
                    credentials(),
                    Shared(std::sync::Arc::clone(&h.wire)),
                    lsr_core::FakeClock::new(now()),
                )
                .unwrap();
                assert_eq!(list_all(&next).map(|_| ()), Err(DROPS_SLASH));
                assert_eq!(shapes(&h.wire), [Some(Shape::List); 6]);
            }
        }

        #[test]
        fn a_listing_of_every_level_of_a_refused_bucket_looks_once() {
            let h = minio();
            let pages = Level::ALL.map(|level| lsr_core::ListAt { level, after: None });
            let answers = block_on(h.store.list_many(&pages, PageLimit::MAX));
            assert!(answers.into_iter().all(|a| a.err() == Some(DROPS_SLASH)));
            assert_eq!(shapes(&h.wire), [Some(Shape::List); 3]);
        }

        #[test]
        fn two_threads_first_writes_to_a_refused_bucket_share_one_look() {
            let h = minio();
            let (store, start) = (&h.store, &std::sync::Barrier::new(2));
            let ends = std::thread::scope(|scope| {
                [key(0, 1, 1), key(9, 1, 1)]
                    .map(|k| {
                        scope.spawn(move || {
                            start.wait();
                            put_through(store, &k, b"new")
                        })
                    })
                    .map(|thread| thread.join().unwrap())
            });
            assert_eq!(ends, [Err(DROPS_SLASH), Err(DROPS_SLASH)]);
            assert_eq!(shapes(&h.wire), [Some(Shape::List); 3]);
        }

        /// A stray under `0000/` is no replica, so the bucket is refused as an empty one.
        #[test]
        fn a_stray_on_a_server_that_drops_the_slash_is_no_replica() {
            let h = minio();
            stray(&h, "0000/readme.txt");
            assert_eq!(listed(&h, Level::ZERO), Err(DROPS_SLASH));
        }

        /// A replica already under `0000/` there is read and continued, and a path never looks.
        #[test]
        fn a_replica_under_0000_or_a_path_on_a_server_that_drops_the_slash_works() {
            let h = minio();
            plant(&h, "", &key(0, 1, 1));
            assert_eq!(listed(&h, Level::ZERO), Ok(1));
            write_all(&h, &key(0, 2, 2), b"new");
            assert_eq!(listed(&h, Level::ZERO), Ok(2));
            assert_eq!(count(&h.wire, Shape::List), 5, "three looks, two listings");
            let h = FakeHarness::new();
            h.wire.inner().name_like_minio();
            write_all(&h, &key(0, 1, 1), b"new");
            assert_eq!(shapes(&h.wire), [Some(Shape::Put)]);
        }

        /// A look that fails is an error, never the refusal, and is not remembered; nor is the
        /// same answer to another look, or another code to that one.
        #[test]
        fn a_failed_look_at_a_server_that_drops_the_slash_is_an_error() {
            for (looks_before, fault) in [
                (0, refused_list(400, NO_DOT_NAMES)),
                (1, refused_list(400, NO_DOT_NAMES)),
                (0, denied_list()),
                (1, refused_list(503, "SlowDown")),
                (2, refused_list(400, "InvalidArgument")),
                (2, denied_list()),
                (
                    2,
                    Fault::TruncateBody {
                        on: Shape::List,
                        keep: 60,
                    },
                ),
            ] {
                let h = minio();
                pass_lists(&h, looks_before);
                h.wire.push(fault.clone());
                let err = listed(&h, Level::ZERO).unwrap_err();
                assert_ne!(err, DROPS_SLASH, "{looks_before} {fault:?}");
                assert_eq!(listed(&h, Level::ZERO), Err(DROPS_SLASH), "{fault:?}");
            }
        }

        /// Only that answer, to that look, says so. Any other is an error and is not remembered.
        #[test]
        fn any_other_refused_look_is_an_error_and_nothing_is_written() {
            for (looks_before, fault) in [
                (0, refused_list(400, NO_DOT_NAMES)),
                (1, refused_list(400, NO_DOT_NAMES)),
                (2, refused_list(400, "InvalidArgument")),
                (2, refused_list(400, "XMinioInvalidObjectName")),
                (2, refused_list(403, NO_DOT_NAMES)),
                (2, refused_list(404, NO_DOT_NAMES)),
                (2, refused_list(500, NO_DOT_NAMES)),
                (
                    2,
                    Fault::ErrorInOkBody {
                        on: Shape::List,
                        code: NO_DOT_NAMES,
                    },
                ),
            ] {
                let h = bare();
                plant(&h, "", &key(0, 1, 1));
                pass_lists(&h, looks_before);
                h.wire.push(fault.clone());
                listed(&h, Level::ZERO).unwrap_err();
                assert_eq!(count(&h.wire, Shape::Put), 0);
                assert_eq!(listed(&h, Level::ZERO), Ok(1), "{fault:?}");
            }
        }

        /// The folder scan after a key was seen under `./` gets no such answer: it is an error.
        #[test]
        fn a_refused_scan_of_the_dot_folder_is_an_error() {
            let h = bare();
            stray(&h, "./0000/!readme.txt");
            pass_lists(&h, 3);
            h.wire.push(refused_list(400, NO_DOT_NAMES));
            listed(&h, Level::ZERO).unwrap_err();
        }

        /// A refusal is not remembered: once the folder is gone, the next request goes on.
        #[test]
        fn a_refusal_ends_when_the_replica_is_moved_away() {
            let h = bare();
            plant(&h, "./", &key(0, 1, 1));
            listed(&h, Level::ZERO).unwrap_err();
            h.wire
                .inner()
                .delete_raw(&format!("./0000/{}", name(&key(0, 1, 1))));
            assert_eq!(listed(&h, Level::ZERO), Ok(0));
        }

        fn stray(h: &FakeHarness, object: &str) {
            h.wire.inner().put_raw(object, b"stray".to_vec(), &[]);
        }

        /// Only a name that parses as an LTX file in a level folder is a replica (Go's
        /// `IsRootLTXKey`); anything else under the layout's folders is not.
        #[test]
        fn a_stray_alone_under_0000_is_no_replica_and_new_files_go_under_slash_0000() {
            let h = bare();
            stray(&h, "0000/readme.txt");
            write_all(&h, &key(0, 1, 1), b"a");
            assert_eq!(
                h.wire.inner().keys(),
                [
                    format!("/0000/{}", name(&key(0, 1, 1))),
                    "0000/readme.txt".to_owned(),
                ]
            );
            // The clean root's fast look sees a stray and reads the ten level folders, one LIST
            // each, after three looks: what Go's probe sends.
            assert_eq!(count(&h.wire, Shape::List), 13);
        }

        #[test]
        fn a_stray_under_0000_beside_a_replica_under_slash_0000_is_not_two_replicas() {
            let h = bare();
            plant(&h, "/", &key(0, 1, 1));
            stray(&h, "0000/readme.txt");
            assert_eq!(listed(&h, Level::ZERO), Ok(1));
            write_all(&h, &key(0, 2, 2), b"new");
            assert!(
                h.wire
                    .inner()
                    .keys()
                    .iter()
                    .all(|k| k.starts_with("/0000/") || k == "0000/readme.txt")
            );
        }

        /// A stray that sorts before the real files of the folder, under each layout.
        #[test]
        fn a_stray_sorted_before_a_real_file_does_not_hide_the_replica() {
            for dir in ["", "/"] {
                let h = bare();
                stray(&h, &format!("{dir}0000/!stray"));
                stray(&h, &format!("{dir}0000/"));
                // A stray in the other layout, which a name-blind look would read as a replica.
                let other = if dir.is_empty() { "/" } else { "" };
                stray(&h, &format!("{other}0000/!stray"));
                plant(&h, dir, &key(0, 1, 1));
                assert_eq!(listed(&h, Level::ZERO), Ok(1), "{dir:?}");
                write_all(&h, &key(0, 2, 2), b"new");
                let new = format!("{dir}0000/{}", name(&key(0, 2, 2)));
                assert!(h.wire.inner().keys().contains(&new), "{dir:?}");
            }
        }

        #[test]
        fn a_directory_marker_is_no_replica() {
            for marker in ["0000/", "/0000/"] {
                let h = bare();
                stray(&h, marker);
                write_all(&h, &key(0, 1, 1), b"a");
                assert!(
                    h.wire
                        .inner()
                        .keys()
                        .contains(&format!("/0000/{}", name(&key(0, 1, 1)))),
                    "{marker:?}"
                );
            }
        }

        /// A folder of strays that a look reads to its end is empty, whether it took one page or
        /// all it reads; the look goes on to the next level and settles on `/0000/`.
        #[test]
        fn a_folder_of_strays_read_to_its_end_is_empty() {
            for strays in [1001, 2000, 4000] {
                let h = bare();
                for i in 0..strays {
                    stray(&h, &format!("0000/!{i:05}"));
                }
                write_all(&h, &key(0, 1, 1), b"a");
                assert!(
                    h.wire
                        .inner()
                        .keys()
                        .contains(&format!("/0000/{}", name(&key(0, 1, 1)))),
                    "{strays}"
                );
            }
        }

        /// A folder fuller of strays than a look reads cannot be decided: an error, never empty.
        #[test]
        fn a_folder_too_full_of_strays_is_an_error_and_nothing_is_written() {
            for layout in [RootLayout::Slash, RootLayout::Clean, RootLayout::Dot] {
                let h = bare();
                for i in 0..4001 {
                    stray(&h, &format!("{layout}!{i:05}"));
                }
                let why = RootRefusal::Undecided(layout);
                assert_eq!(
                    listed(&h, Level::ZERO),
                    Err(StoreError::RootRefused { why })
                );
                assert_eq!(count(&h.wire, Shape::Put), 0);
            }
        }

        /// A name that starts like a level directory, or a level no replica uses, does not hide a
        /// replica behind it from the one-key look.
        #[test]
        fn a_stray_name_before_the_levels_does_not_hide_a_replica() {
            let h = bare();
            h.wire.inner().put_raw("000-notes.txt", b"x".to_vec(), &[]);
            plant(&h, "", &key(1, 1, 4));
            assert_eq!(listed(&h, Level::new(1).unwrap()), Ok(1));
            write_all(&h, &key(0, 5, 5), b"new");
            assert!(
                h.wire
                    .inner()
                    .keys()
                    .contains(&format!("0000/{}", name(&key(0, 5, 5))))
            );
        }

        /// A refused listing is the answer, whichever layout it was and whatever the other holds:
        /// the replica may be under the one that cannot be listed, and a store that went on would
        /// begin a second beside it. The look is not remembered.
        #[test]
        fn a_layout_the_credentials_may_not_list_is_an_error_and_nothing_is_written() {
            // The slash layout is looked at first, the clean root second, the dot folder third.
            for (looks_before, replica_under) in [
                (0, None),
                (1, None),
                (2, None),
                (0, Some("")),
                (1, Some("/")),
                (2, Some("/")),
                (2, Some("")),
            ] {
                let h = bare();
                if let Some(dir) = replica_under {
                    plant(&h, dir, &key(0, 1, 1));
                }
                let before = h.wire.inner().keys();
                for _ in 0..looks_before {
                    h.wire.push(Fault::Pass { on: Shape::List });
                }
                h.wire.push(denied_list());
                let denied = Err(StoreError::Denied {
                    op: lsr_core::StoreOp::List,
                    why: Denied::Permission,
                });
                assert_eq!(
                    listed(&h, Level::ZERO),
                    denied,
                    "{looks_before} {replica_under:?}"
                );
                assert_eq!(count(&h.wire, Shape::Put), 0);
                assert_eq!(h.wire.inner().keys(), before);
                assert!(
                    listed(&h, Level::ZERO).is_ok(),
                    "the next request looks again"
                );
            }
        }

        #[test]
        fn no_layout_listable_is_denied_and_a_bad_signature_is_not_skipped() {
            let h = bare();
            h.wire.push(denied_list());
            h.wire.push(denied_list());
            assert_eq!(
                listed(&h, Level::ZERO),
                Err(StoreError::Denied {
                    op: lsr_core::StoreOp::List,
                    why: Denied::Permission
                })
            );
            let h = bare();
            h.wire.push(Fault::Status {
                on: Shape::List,
                status: 403,
                code: Some("SignatureDoesNotMatch"),
                retry_after: None,
            });
            assert!(matches!(
                listed(&h, Level::ZERO),
                Err(StoreError::Denied {
                    why: Denied::Credentials,
                    ..
                })
            ));
            assert_eq!(
                count(&h.wire, Shape::List),
                1,
                "it stops at the first bad answer"
            );
        }
    }

    /// Every request goes out with the empty segment unchanged, in both URL styles.
    #[test]
    fn every_request_form_keeps_the_empty_segment_in_its_url() {
        for (style, lead) in [
            (UrlStyle::Path, "/bucket//0000/"),
            (UrlStyle::VirtualHost, "//0000/"),
        ] {
            let config = bare_config().with_style(style);
            let b = lsr_store_s3::RequestBuilder::new(&config, &credentials()).unwrap();
            let k = key(0, 1, 1);
            let want = format!("{lead}{}", name(&k));
            let urls = [
                b.put_object(now(), &k, b"x".to_vec(), now()).unwrap(),
                b.head(now(), &k).unwrap(),
                b.get_range(now(), &k, 0, ReadLen::new(1).unwrap()).unwrap(),
                b.create_multipart(now(), &k, now()).unwrap(),
            ];
            for request in urls {
                assert_eq!(request.url().path(), want, "{style:?}");
            }
            let list = b.list_page(now(), Level::ZERO, None, limit(10)).unwrap();
            let prefix = list
                .url()
                .query_pairs()
                .find(|(n, _)| n == "prefix")
                .map(|(_, v)| v.into_owned());
            assert_eq!(prefix.as_deref(), Some("/0000/"), "{style:?}");
        }
    }
}
