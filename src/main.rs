use std::{
    collections::{HashMap, HashSet},
    env,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail};
use bcrypt::hash;
use chrono::{DateTime, TimeZone, Utc};
use diesel::{ExpressionMethods, QueryDsl, delete, insert_into, sql_query};
use diesel_async::{AsyncConnection, RunQueryDsl};
use gumdrop::Options;
use indicatif::ProgressBar;
use lemmy_db_schema::{
    CommunityVisibility, RegistrationMode,
    newtypes::{CommentId, DbUrl, PostId},
    schema::{comment_like, community, post, post_like},
    source::{
        comment::{Comment, CommentInsertForm, CommentLikeForm},
        community::{Community, CommunityInsertForm},
        local_site::{LocalSite, LocalSiteUpdateForm},
        local_user::{LocalUser, LocalUserInsertForm},
        person::{Person, PersonInsertForm},
        post::{Post, PostInsertForm, PostLikeForm},
    },
    traits::{ApubActor, Crud},
    utils::{ActualDbPool, DbPool, build_db_pool, get_conn},
};
use lemmy_db_views::structs::SiteView;
use log::{LevelFilter, error, info};
use rand::{RngExt, distr::Alphanumeric};
use serde::Deserialize;
use tokio::fs;
use url::Url;
use walkdir::WalkDir;

const MIRROR_USER_BCRYPT_COST: u32 = 4;

#[derive(Debug, Options)]
struct CommandOptions {
    #[options(help = "print help message")]
    help: bool,
    #[options(help = "be verbose")]
    verbose: bool,
    #[options(command)]
    command: Option<Command>,
}

#[derive(Debug, Options)]
enum Command {
    #[options(help = "insert a BDFR/arctic-reshift JSON archive into a Lemmy database")]
    Import(ImportOptions),
}

#[derive(Debug, Options)]
struct ImportOptions {
    #[options(help = "print import help message")]
    help: bool,
    #[options(help = "archive folder path")]
    archive_path: Option<PathBuf>,
    #[options(help = "newline-delimited list of JSON files to import")]
    file_list: Option<PathBuf>,
    #[options(help = "write failed JSON file paths (one per line) to this file")]
    failed_list: Option<PathBuf>,
    #[options(help = "only create mirror users; do not insert posts")]
    gen_users_only: bool,
    #[options(help = "force all posts to be not marked NSFW")]
    dont_mark_nsfw: bool,
    #[options(help = "load users from the database for each post (compatibility option)")]
    load_users_every_post: bool,
    #[options(help = "show only progress and errors")]
    only_progress: bool,
    #[options(help = "compatibility option; imports are always sequential")]
    no_tasks: bool,
    #[options(help = "map imported authors to this single username (plus OP suffix)")]
    username_override: Option<String>,
    #[options(help = "assign anonymous pseudonyms consistently per post (nona_op, nona_001..)")]
    anonymize_per_post: bool,
    #[options(help = "salt used for per-post pseudonym hashing")]
    anon_salt: Option<String>,
    #[options(help = "shared pseudonym pool size (default: 250)")]
    anon_pool_size: Option<usize>,
    #[options(help = "override target Lemmy community name")]
    community_override: Option<String>,
    #[options(help = "create target Lemmy community automatically if missing")]
    ensure_community: bool,
    #[options(help = "ensure registrations and federation are disabled in local_site")]
    close_registrations: bool,
    #[options(help = "skip posts and comment subtrees with a score below 1")]
    skip_low_score: bool,
    #[options(help = "cap synthetic voter accounts per post/comment (0 = uncapped)")]
    max_score_voters: Option<usize>,
    #[options(help = "skip posts whose source ap_id already exists in the database")]
    skip_existing: bool,
    #[options(help = "set synchronous_commit = off per transaction for faster bulk seed")]
    async_commit: bool,
}

#[derive(Debug, Deserialize)]
struct RedditPost {
    title: String,
    #[serde(default)]
    url: String,
    #[serde(default)]
    selftext: String,
    #[serde(default)]
    score: i32,
    permalink: String,
    id: String,
    #[serde(default = "default_deleted")]
    author: String,
    #[serde(default)]
    over_18: bool,
    #[serde(default)]
    locked: bool,
    created_utc: f64,
    #[serde(default)]
    comments: Vec<RedditComment>,
}

#[derive(Debug, Deserialize)]
struct RedditComment {
    #[serde(default = "default_deleted")]
    author: String,
    id: String,
    #[serde(default)]
    score: i32,
    #[serde(default)]
    body: String,
    #[serde(default)]
    distinguished: Option<String>,
    created_utc: f64,
    #[serde(default)]
    replies: Vec<RedditComment>,
}

fn default_deleted() -> String {
    "[deleted]".to_owned()
}

#[derive(Default)]
struct ImportStats {
    succeeded: usize,
    skipped: usize,
    failed: usize,
}

struct Importer<'a> {
    pool: &'a ActualDbPool,
    site_view: SiteView,
    communities: HashMap<String, Community>,
    existing_ap_ids: HashSet<String>,
    options: &'a ImportOptions,
    users: HashMap<String, Person>,
    voters: Vec<Person>,
}

impl<'a> Importer<'a> {
    async fn process_file(&mut self, path: &Path) -> Result<ProcessResult> {
        let contents = fs::read(path)
            .await
            .with_context(|| format!("failed to read {}", path.display()))?;
        let post: RedditPost = serde_json::from_slice(&contents)
            .with_context(|| format!("failed to parse JSON in {}", path.display()))?;

        if self.options.skip_existing {
            let ap_id = source_post_url(&post.id)?;
            if self.existing_ap_ids.contains(ap_id.as_str()) {
                return Ok(ProcessResult::Skipped);
            }
        }

        let community_name = if self.options.gen_users_only {
            None
        } else {
            Some(self.resolve_community_name(path, &post)?)
        };

        let mut pool = DbPool::Pool(self.pool);
        let mut connection = get_conn(&mut pool)
            .await
            .context("failed to obtain a database connection")?;

        let async_commit = self.options.async_commit;
        let community_name_ref = community_name.as_deref();
        let transaction_result = connection
            .transaction(|connection| {
                Box::pin(async {
                    if async_commit {
                        sql_query("SET LOCAL synchronous_commit = off")
                            .execute(connection)
                            .await
                            .context("failed to set synchronous_commit = off")?;
                    }
                    let mut transaction_pool = DbPool::Conn(connection);
                    let community = match community_name_ref {
                        Some(name) => Some(
                            self.get_or_create_community(&mut transaction_pool, name)
                                .await?,
                        ),
                        None => None,
                    };
                    self.import_post(&mut transaction_pool, &post, community.as_ref())
                        .await
                })
            })
            .await;

        match transaction_result {
            Ok(result) => Ok(result),
            Err(import_error) => {
                // Rollbacks may have reverted cached users, voters, or newly created communities.
                self.users.clear();
                self.voters.clear();
                if let Some(name) = community_name {
                    let mut pool = DbPool::Pool(self.pool);
                    if let Ok(mut conn) = get_conn(&mut pool).await {
                        if let Ok(rows) = community::table.load::<Community>(&mut conn).await {
                            self.communities =
                                rows.into_iter().map(|c| (c.name.clone(), c)).collect();
                        } else {
                            self.communities.remove(&name);
                        }
                    }
                }
                Err(import_error).with_context(|| format!("failed to import {}", path.display()))
            }
        }
    }

    fn resolve_community_name(&self, path: &Path, post: &RedditPost) -> Result<String> {
        if let Some(ref override_name) = self.options.community_override {
            let trimmed = override_name.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_owned());
            }
        }
        post.permalink
            .strip_prefix("/r/")
            .and_then(|value| value.split('/').next())
            .filter(|value| !value.is_empty())
            .map(|value| format!("{value}Mirror"))
            .ok_or_else(|| anyhow!("{} has no usable subreddit permalink", path.display()))
    }

    async fn get_or_create_community(
        &mut self,
        pool: &mut DbPool<'_>,
        community_name: &str,
    ) -> Result<Community> {
        if let Some(existing) = self.communities.get(community_name) {
            return Ok(existing.clone());
        }

        if !self.options.ensure_community {
            bail!("Lemmy community does not exist: {community_name}");
        }

        let form = CommunityInsertForm::builder()
            .name(community_name.to_owned())
            .title(community_name.to_owned())
            .public_key(self.site_view.site.public_key.clone())
            .instance_id(self.site_view.site.instance_id)
            .local(Some(true))
            .nsfw(Some(false))
            .visibility(Some(CommunityVisibility::Public))
            .build();
        let created = Community::create(pool, &form)
            .await
            .with_context(|| format!("failed to create Lemmy community {community_name}"))?;
        info!("Created Lemmy community: {community_name}");
        self.communities
            .insert(community_name.to_owned(), created.clone());
        Ok(created)
    }

    async fn import_post(
        &mut self,
        pool: &mut DbPool<'_>,
        post: &RedditPost,
        community: Option<&Community>,
    ) -> Result<ProcessResult> {
        let pseudonyms = if self.options.anonymize_per_post {
            let salt = self.options.anon_salt.as_deref().unwrap_or("");
            let pool_size = self.options.anon_pool_size.unwrap_or(250).max(1);
            Some(assign_post_pseudonyms(post, salt, pool_size))
        } else {
            None
        };

        if self.options.gen_users_only {
            self.create_users_for_post(pool, post, pseudonyms.as_ref())
                .await?;
            return Ok(ProcessResult::Imported);
        }

        if self.options.skip_low_score && post.score < 1 {
            return Ok(ProcessResult::Skipped);
        }

        let community = community.ok_or_else(|| anyhow!("no community was resolved for post"))?;
        let post_username = resolve_username(
            &post.author,
            true,
            self.options.username_override.as_deref(),
            pseudonyms.as_ref(),
        );
        let post_author = self.get_or_create_named_user(pool, &post_username).await?;
        let published = reddit_timestamp(post.created_utc)?;
        let title = truncate_chars(&post.title, 200);
        let post_deleted = is_deleted_author(&post.author) && post.selftext == "[deleted]";
        let post_form = PostInsertForm::builder()
            .name(title)
            .creator_id(post_author.id)
            .community_id(community.id)
            .nsfw(Some(!self.options.dont_mark_nsfw && post.over_18))
            .locked(Some(post.locked))
            .deleted(Some(post_deleted))
            .removed(Some(false))
            .local(Some(true))
            .url(parse_db_url(&post.url))
            .body(Some(post.selftext.clone()))
            .published(Some(published))
            .ap_id(Some(source_post_url(&post.id)?.into()))
            .build();

        let imported_post = Post::insert_apub(pool, Utc::now(), &post_form)
            .await
            .context("failed to upsert post")?;

        self.apply_post_score(pool, imported_post.id, post.score)
            .await?;

        let mut imported_comments = HashMap::<String, Comment>::new();
        let mut flattened_comments = Vec::new();
        flatten_comments(
            &post.comments,
            None,
            self.options.skip_low_score,
            &mut flattened_comments,
        );

        for (parent_id, comment) in flattened_comments {
            let parent_path = parent_id
                .and_then(|id| imported_comments.get(id))
                .map(|parent| &parent.path);
            let author_is_op = !is_deleted_author(&post.author)
                && !is_deleted_author(&comment.author)
                && comment.author == post.author;
            let comment_username = resolve_username(
                &comment.author,
                author_is_op,
                self.options.username_override.as_deref(),
                pseudonyms.as_ref(),
            );
            let author = self
                .get_or_create_named_user(pool, &comment_username)
                .await?;
            let comment_form = CommentInsertForm::builder()
                .creator_id(author.id)
                .post_id(imported_post.id)
                .content(comment.body.clone())
                .published(Some(reddit_timestamp(comment.created_utc)?))
                .deleted(Some(comment.body == "[deleted]"))
                .removed(Some(comment.body == "[removed]"))
                .local(Some(true))
                .distinguished(Some(comment.distinguished.is_some()))
                .ap_id(Some(source_comment_url(&post.id, &comment.id)?.into()))
                .build();

            let imported_comment =
                Comment::insert_apub(pool, Some(Utc::now()), &comment_form, parent_path)
                    .await
                    .with_context(|| format!("failed to upsert comment {}", comment.id))?;

            imported_comments.insert(comment.id.clone(), imported_comment.clone());
            self.apply_comment_score(pool, imported_comment.id, imported_post.id, comment.score)
                .await?;
        }

        Ok(ProcessResult::Imported)
    }

    async fn create_users_for_post(
        &mut self,
        pool: &mut DbPool<'_>,
        post: &RedditPost,
        pseudonyms: Option<&HashMap<String, String>>,
    ) -> Result<()> {
        let post_username = resolve_username(
            &post.author,
            true,
            self.options.username_override.as_deref(),
            pseudonyms,
        );
        self.get_or_create_named_user(pool, &post_username).await?;

        let mut comments = Vec::new();
        flatten_comments(&post.comments, None, false, &mut comments);
        for (_, comment) in comments {
            let is_op = !is_deleted_author(&post.author)
                && !is_deleted_author(&comment.author)
                && comment.author == post.author;
            let username = resolve_username(
                &comment.author,
                is_op,
                self.options.username_override.as_deref(),
                pseudonyms,
            );
            self.get_or_create_named_user(pool, &username).await?;
        }
        Ok(())
    }

    fn effective_voter_count(&self, score: i32) -> Result<usize> {
        let raw = usize::try_from(score.unsigned_abs())
            .context("score is too large to represent")?;
        Ok(match self.options.max_score_voters {
            Some(cap) if cap > 0 => raw.min(cap),
            _ => raw,
        })
    }

    async fn ensure_voters(&mut self, pool: &mut DbPool<'_>, count: usize) -> Result<()> {
        while self.voters.len() < count {
            let username = format!("reddit-vote-{}", self.voters.len() + 1);
            let user = self.get_or_create_named_user(pool, &username).await?;
            self.voters.push(user);
        }
        Ok(())
    }

    async fn get_or_create_named_user(
        &mut self,
        pool: &mut DbPool<'_>,
        username: &str,
    ) -> Result<Person> {
        if let Some(user) = self.users.get(username) {
            return Ok(user.clone());
        }

        if let Some(user) = Person::read_from_name(pool, username, false)
            .await
            .context("failed to look up mirror user")?
        {
            self.users.insert(username.to_owned(), user.clone());
            return Ok(user);
        }

        let person_form = PersonInsertForm::new(
            username.to_owned(),
            self.site_view.site.public_key.clone(),
            self.site_view.site.instance_id,
        );
        let user = Person::create(pool, &person_form)
            .await
            .with_context(|| format!("failed to create mirror user {username}"))?;
        let random_password = random_string(32);
        let password_hash = hash(random_password, MIRROR_USER_BCRYPT_COST)
            .context("failed to hash generated mirror user password")?;
        let local_user_form = LocalUserInsertForm::new(user.id, password_hash);
        LocalUser::create(pool, &local_user_form, vec![])
            .await
            .with_context(|| format!("failed to create local user record for {username}"))?;
        self.users.insert(username.to_owned(), user.clone());
        Ok(user)
    }

    async fn apply_post_score(
        &mut self,
        pool: &mut DbPool<'_>,
        post_id: PostId,
        score: i32,
    ) -> Result<()> {
        let count = self.effective_voter_count(score)?;
        self.ensure_voters(pool, count).await?;
        let connection = &mut get_conn(pool).await?;
        let stale_voter_ids: Vec<_> = self.voters[count..].iter().map(|user| user.id).collect();
        if !stale_voter_ids.is_empty() {
            delete(
                post_like::table
                    .filter(post_like::post_id.eq(post_id))
                    .filter(post_like::person_id.eq_any(&stale_voter_ids)),
            )
            .execute(connection)
            .await
            .context("failed to remove stale post votes")?;
        }
        if count == 0 {
            return Ok(());
        }

        let score_value = if score >= 0 { 1 } else { -1 };
        let forms: Vec<_> = self.voters[..count]
            .iter()
            .map(|user| PostLikeForm {
                post_id,
                person_id: user.id,
                score: score_value,
            })
            .collect();
        insert_into(post_like::table)
            .values(&forms)
            .on_conflict((post_like::post_id, post_like::person_id))
            .do_update()
            .set(post_like::score.eq(score_value))
            .execute(connection)
            .await
            .context("failed to apply post score")?;
        Ok(())
    }

    async fn apply_comment_score(
        &mut self,
        pool: &mut DbPool<'_>,
        comment_id: CommentId,
        post_id: PostId,
        score: i32,
    ) -> Result<()> {
        let count = self.effective_voter_count(score)?;
        self.ensure_voters(pool, count).await?;
        let connection = &mut get_conn(pool).await?;
        let stale_voter_ids: Vec<_> = self.voters[count..].iter().map(|user| user.id).collect();
        if !stale_voter_ids.is_empty() {
            delete(
                comment_like::table
                    .filter(comment_like::comment_id.eq(comment_id))
                    .filter(comment_like::person_id.eq_any(&stale_voter_ids)),
            )
            .execute(connection)
            .await
            .context("failed to remove stale comment votes")?;
        }
        if count == 0 {
            return Ok(());
        }

        let score_value = if score >= 0 { 1 } else { -1 };
        let forms: Vec<_> = self.voters[..count]
            .iter()
            .map(|user| CommentLikeForm {
                comment_id,
                post_id,
                person_id: user.id,
                score: score_value,
            })
            .collect();
        insert_into(comment_like::table)
            .values(&forms)
            .on_conflict((comment_like::comment_id, comment_like::person_id))
            .do_update()
            .set(comment_like::score.eq(score_value))
            .execute(connection)
            .await
            .context("failed to apply comment score")?;
        Ok(())
    }
}

#[derive(Debug)]
enum ProcessResult {
    Imported,
    Skipped,
}

#[tokio::main]
async fn main() -> Result<()> {
    let options = CommandOptions::parse_args_default_or_exit();
    let only_progress = matches!(
        &options.command,
        Some(Command::Import(import_options)) if import_options.only_progress
    );
    init_logging(options.verbose, only_progress);

    match options.command {
        Some(Command::Import(import_options)) => run_import(import_options).await,
        None => bail!("no command supplied; use import --archive-path <dir> or --file-list <file>"),
    }
}

async fn run_import(options: ImportOptions) -> Result<()> {
    if options.archive_path.is_none() && options.file_list.is_none() {
        bail!("provide either --archive-path <dir> or --file-list <path>");
    }
    if let Some(ref archive_path) = options.archive_path
        && !archive_path.is_dir()
    {
        bail!("archive path is not a directory: {}", archive_path.display());
    }
    if options.no_tasks {
        info!("imports are processed sequentially; --no-tasks is retained for compatibility");
    }
    if options.load_users_every_post {
        info!("--load-users-every-post is deprecated and ignored; users are cached safely");
    }

    require_env("LEMMY_INITIALIZE_WITH_DEFAULT_SETTINGS")?;
    require_env("LEMMY_DATABASE_URL")?;

    let files = if let Some(ref list_path) = options.file_list {
        collect_listed_files(list_path).await?
    } else {
        collect_archive_files(options.archive_path.as_ref().unwrap())?
    };

    if files.is_empty() {
        info!("no JSON files to import");
        return Ok(());
    }

    info!("connecting to Lemmy database");
    let actual_pool = build_db_pool()
        .await
        .map_err(|error| anyhow!("failed to create Lemmy database pool: {error:?}"))?;
    let mut db_pool = DbPool::Pool(&actual_pool);

    if options.close_registrations {
        let update_form = LocalSiteUpdateForm {
            registration_mode: Some(RegistrationMode::Closed),
            federation_enabled: Some(false),
            enable_nsfw: Some(true),
            ..Default::default()
        };
        LocalSite::update(&mut db_pool, &update_form)
            .await
            .context("failed to lock down local_site (registration_mode=Closed, federation_enabled=false)")?;
        info!("Verified local_site settings: registration_mode=Closed, federation_enabled=false, enable_nsfw=true");
    }

    let site_view = SiteView::read_local(&mut db_pool)
        .await
        .context("failed to read local Lemmy site")?
        .ok_or_else(|| anyhow!("no local Lemmy site is configured"))?;
    let mut connection = get_conn(&mut db_pool)
        .await
        .context("failed to obtain a database connection")?;
    let communities = community::table
        .load::<Community>(&mut connection)
        .await
        .context("failed to load Lemmy communities")?
        .into_iter()
        .map(|community| (community.name.clone(), community))
        .collect();

    let existing_ap_ids: HashSet<String> = if options.skip_existing {
        let ap_ids = post::table
            .select(post::ap_id)
            .load::<DbUrl>(&mut connection)
            .await
            .context("failed to load existing post ap_ids")?;
        info!("Loaded {} existing posts to skip", ap_ids.len());
        ap_ids.into_iter().map(|u| u.to_string()).collect()
    } else {
        HashSet::new()
    };

    let progress = ProgressBar::new(files.len() as u64);
    progress.enable_steady_tick(Duration::from_millis(100));
    let mut importer = Importer {
        pool: &actual_pool,
        site_view,
        communities,
        existing_ap_ids,
        options: &options,
        users: HashMap::new(),
        voters: Vec::new(),
    };
    let mut stats = ImportStats::default();
    let mut failed_paths = Vec::new();

    for path in files {
        match importer.process_file(&path).await {
            Ok(ProcessResult::Imported) => stats.succeeded += 1,
            Ok(ProcessResult::Skipped) => stats.skipped += 1,
            Err(import_error) => {
                stats.failed += 1;
                failed_paths.push(path.display().to_string());
                error!("{import_error:#} (file: {})", path.display());
            }
        }
        progress.inc(1);
    }
    progress.finish();

    if let Some(ref failed_list_path) = options.failed_list {
        let content = if failed_paths.is_empty() {
            String::new()
        } else {
            format!("{}\n", failed_paths.join("\n"))
        };
        fs::write(failed_list_path, content)
            .await
            .with_context(|| format!("failed to write {}", failed_list_path.display()))?;
    }

    info!(
        "import complete: {} succeeded, {} skipped, {} failed",
        stats.succeeded, stats.skipped, stats.failed
    );
    if stats.failed > 0 {
        bail!("{} archive files failed to import", stats.failed);
    }
    Ok(())
}

fn init_logging(verbose: bool, only_progress: bool) {
    let mut builder = env_logger::Builder::new();
    builder.filter_level(if only_progress {
        LevelFilter::Error
    } else if verbose {
        LevelFilter::Debug
    } else {
        LevelFilter::Info
    });
    builder.init();
}

fn require_env(name: &str) -> Result<String> {
    env::var(name).with_context(|| format!("set {name} before running the importer"))
}

async fn collect_listed_files(list_path: &Path) -> Result<Vec<PathBuf>> {
    let content = fs::read_to_string(list_path)
        .await
        .with_context(|| format!("failed to read file list {}", list_path.display()))?;
    Ok(content
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(PathBuf::from)
        .collect())
}

fn collect_archive_files(path: &Path) -> Result<Vec<PathBuf>> {
    WalkDir::new(path)
        .into_iter()
        .map(|entry| entry.with_context(|| format!("failed to walk {}", path.display())))
        .filter_map(|entry| match entry {
            Ok(entry) if entry.file_type().is_file() => Some(Ok(entry.into_path())),
            Ok(_) => None,
            Err(error) => Some(Err(error)),
        })
        .filter(|entry| {
            entry.as_ref().map_or(true, |path| {
                path.extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
            })
        })
        .collect()
}

fn flatten_comments<'a>(
    comments: &'a [RedditComment],
    parent_id: Option<&'a str>,
    skip_low_score: bool,
    output: &mut Vec<(Option<&'a str>, &'a RedditComment)>,
) {
    for comment in comments {
        if skip_low_score && comment.score < 1 {
            continue;
        }
        output.push((parent_id, comment));
        flatten_comments(&comment.replies, Some(&comment.id), skip_low_score, output);
    }
}

fn is_deleted_author(author: &str) -> bool {
    let trimmed = author.trim();
    trimmed.is_empty() || trimmed == "[deleted]" || trimmed == "[removed]"
}

fn is_automod(author: &str) -> bool {
    author.eq_ignore_ascii_case("AutoModerator")
}

fn assign_post_pseudonyms(
    post: &RedditPost,
    salt: &str,
    pool_size: usize,
) -> HashMap<String, String> {
    let mut earliest: HashMap<&str, (f64, &str)> = HashMap::new();
    collect_author_first_seen(&post.comments, &mut earliest);

    let mut authors: Vec<(&str, f64, &str)> = earliest
        .into_iter()
        .filter(|(author, _)| {
            !is_deleted_author(author)
                && !is_automod(author)
                && (is_deleted_author(&post.author) || *author != post.author)
        })
        .map(|(author, (ts, id))| (author, ts, id))
        .collect();

    authors.sort_by(|a, b| {
        a.1.total_cmp(&b.1)
            .then_with(|| a.2.cmp(b.2))
            .then_with(|| a.0.cmp(b.0))
    });

    let mut used_slots = HashSet::new();
    let mut mapping = HashMap::new();
    let mut overflow_slot = pool_size + 1;

    for (author, _, _) in authors {
        let start = (salted_hash_u64(salt, &post.id, author) as usize % pool_size) + 1;
        let mut chosen = None;
        for offset in 0..pool_size {
            let candidate = ((start - 1 + offset) % pool_size) + 1;
            if used_slots.insert(candidate) {
                chosen = Some(candidate);
                break;
            }
        }
        let slot = chosen.unwrap_or_else(|| {
            while !used_slots.insert(overflow_slot) {
                overflow_slot += 1;
            }
            overflow_slot
        });
        mapping.insert(author.to_owned(), format!("nona_{slot:03}"));
    }

    mapping
}

fn collect_author_first_seen<'a>(
    comments: &'a [RedditComment],
    earliest: &mut HashMap<&'a str, (f64, &'a str)>,
) {
    for comment in comments {
        let entry = earliest
            .entry(comment.author.as_str())
            .or_insert((comment.created_utc, comment.id.as_str()));
        if comment.created_utc < entry.0
            || (comment.created_utc == entry.0 && comment.id.as_str() < entry.1)
        {
            *entry = (comment.created_utc, comment.id.as_str());
        }
        collect_author_first_seen(&comment.replies, earliest);
    }
}

fn salted_hash_u64(salt: &str, post_id: &str, author: &str) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for part in [salt.as_bytes(), b":", post_id.as_bytes(), b":", author.as_bytes()] {
        for &byte in part {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
    }
    hash
}

fn resolve_username(
    source: &str,
    is_op: bool,
    override_username: Option<&str>,
    pseudonyms: Option<&HashMap<String, String>>,
) -> String {
    if let Some(pseudonyms) = pseudonyms {
        if is_deleted_author(source) {
            return "nona_deleted".to_owned();
        }
        if is_automod(source) {
            return "nona_automod".to_owned();
        }
        if is_op {
            return "nona_op".to_owned();
        }
        if let Some(label) = pseudonyms.get(source) {
            return label.clone();
        }
        // Fallback for unexpected callers outside comment tree
        let slot = (salted_hash_u64("", "fallback", source) as usize % 250) + 1;
        return format!("nona_{slot:03}");
    }

    if let Some(override_username) = override_username {
        let suffix = if is_op { " OP" } else { "" };
        return fit_username(&format!("{override_username}{suffix}"));
    }

    let cleaned: String = source
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '_' || character == '-' {
                character
            } else {
                '_'
            }
        })
        .collect();
    let base = if cleaned.is_empty() { "user" } else { &cleaned };
    fit_username(&format!("{base}-mirror"))
}

fn reddit_timestamp(seconds: f64) -> Result<DateTime<Utc>> {
    if !seconds.is_finite() {
        bail!("Reddit timestamp is not finite: {seconds}");
    }
    let seconds = seconds.trunc();
    if seconds < i64::MIN as f64 || seconds > i64::MAX as f64 {
        bail!("Reddit timestamp is out of range: {seconds}");
    }
    Utc.timestamp_opt(seconds as i64, 0)
        .single()
        .ok_or_else(|| anyhow!("invalid Reddit timestamp: {seconds}"))
}

fn fit_username(value: &str) -> String {
    if value.chars().count() <= 20 {
        return value.to_owned();
    }
    let prefix = truncate_chars(value, 13);
    format!("{prefix}-{:06x}", stable_hash(value))
}

fn truncate_chars(value: &str, max_chars: usize) -> String {
    value.chars().take(max_chars).collect()
}

fn stable_hash(value: &str) -> u32 {
    value.bytes().fold(0x811c9dc5_u32, |hash, byte| {
        hash.wrapping_mul(0x01000193).wrapping_add(u32::from(byte))
    })
}

fn random_string(length: usize) -> String {
    rand::rng()
        .sample_iter(&Alphanumeric)
        .take(length)
        .map(char::from)
        .collect()
}

fn parse_db_url(value: &str) -> Option<DbUrl> {
    Url::parse(value).ok().map(Into::into)
}

fn source_post_url(post_id: &str) -> Result<Url> {
    Url::parse(&format!(
        "https://reddit2lemmy.invalid/import/post/{post_id}"
    ))
    .context("invalid Reddit post ID for source URL")
}

fn source_comment_url(post_id: &str, comment_id: &str) -> Result<Url> {
    Url::parse(&format!(
        "https://reddit2lemmy.invalid/import/post/{post_id}/comment/{comment_id}"
    ))
    .context("invalid Reddit comment ID for source URL")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_post() -> RedditPost {
        RedditPost {
            title: "Hello".into(),
            url: "https://example.com".into(),
            selftext: "Body".into(),
            score: 10,
            permalink: "/r/estrogel/comments/p1/hello/".into(),
            id: "p1".into(),
            author: "alice".into(),
            over_18: false,
            locked: false,
            created_utc: 1700000000.0,
            comments: vec![
                RedditComment {
                    author: "bob".into(),
                    id: "c1".into(),
                    score: 5,
                    body: "hi".into(),
                    distinguished: None,
                    created_utc: 1700000010.0,
                    replies: vec![RedditComment {
                        author: "alice".into(),
                        id: "c2".into(),
                        score: 3,
                        body: "thanks".into(),
                        distinguished: None,
                        created_utc: 1700000020.0,
                        replies: vec![],
                    }],
                },
                RedditComment {
                    author: "carol".into(),
                    id: "c3".into(),
                    score: 0,
                    body: "low score".into(),
                    distinguished: None,
                    created_utc: 1700000030.0,
                    replies: vec![],
                },
                RedditComment {
                    author: "[deleted]".into(),
                    id: "c4".into(),
                    score: 1,
                    body: "[deleted]".into(),
                    distinguished: None,
                    created_utc: 1700000040.0,
                    replies: vec![],
                },
            ],
        }
    }

    #[test]
    fn per_post_pseudonyms_are_consistent_and_unlinkable() {
        let mut p1 = sample_post();
        let map1 = assign_post_pseudonyms(&p1, "secret", 250);
        assert_ne!(map1["bob"], map1["carol"]);
        assert!(!map1.contains_key("alice"));
        assert!(!map1.contains_key("[deleted]"));

        // Same author on a different post gets a different pseudonym.
        p1.id = "p2".into();
        let map2 = assign_post_pseudonyms(&p1, "secret", 250);
        assert_ne!(map1["bob"], map2["bob"]);

        // OP resolves to nona_op, deleted resolves to nona_deleted.
        assert_eq!(resolve_username("alice", true, None, Some(&map1)), "nona_op");
        assert_eq!(
            resolve_username("[deleted]", false, None, Some(&map1)),
            "nona_deleted"
        );
        assert_eq!(
            resolve_username("AutoModerator", false, None, Some(&map1)),
            "nona_automod"
        );
    }
}
