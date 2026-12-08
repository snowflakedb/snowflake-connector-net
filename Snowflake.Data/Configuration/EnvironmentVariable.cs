using System;

namespace Snowflake.Data.Configuration;

internal readonly record struct EnvVar<T>
{
    public readonly string Name;
    public readonly T DefaultValue;
    public readonly EnvVarParseMode ParseMode;

    public EnvVar(string name, T defaultValue, EnvVarParseMode parseMode = EnvVarParseMode.Default)
    {
        Name = name;
        DefaultValue = defaultValue;
        ParseMode = parseMode;
    }
};

internal static class EnvVars
{
    internal static readonly EnvVar<bool> DisableMinicore = new("SF_DISABLE_MINICORE", false);
    internal static readonly EnvVar<bool> EnableAwsWifOutboundToken = new("SNOWFLAKE_ENABLE_AWS_WIF_OUTBOUND_TOKEN", false);
    internal static readonly EnvVar<bool> SkipTokenFilePermissionsVerification = new("SKIP_TOKEN_FILE_PERMISSIONS_VERIFICATION", false);
    internal static readonly EnvVar<bool> SkipWarnForFilePermissionsVerification = new("SF_SKIP_WARNING_FOR_READ_PERMISSIONS_ON_CONFIG_FILE", false);
    internal static readonly EnvVar<bool> DisablePlatformDetection = new("SNOWFLAKE_DISABLE_PLATFORM_DETECTION", false);
    internal static readonly EnvVar<bool> PutDisableInMemoryCompress = new("SF_PUT_DISABLE_IN_MEMORY_COMPRESS", false);
    // Read only from the process environment; there is no connection string property for it.
    internal static readonly EnvVar<bool> EnableLocalFsStage = new("SNOWFLAKE_ENABLE_LOCAL_FS_STAGE", false);
    internal static readonly EnvVar<int> CrlValidityTime = new("SF_CRL_VALIDITY_TIME", 1);
    internal static readonly EnvVar<int> CrlCacheRemovalDelay = new("SF_CRL_CACHE_REMOVAL_DELAY", 7);
    internal static readonly EnvVar<TimeSpan> ChunkDownloadIdleTimeout = new("SF_CHUNK_DOWNLOAD_IDLE_TIMEOUT", TimeSpan.FromSeconds(180), EnvVarParseMode.FromSeconds);
    internal static readonly EnvVar<TimeSpan> ChunkDownloadReadTimeout = new("SF_CHUNK_DOWNLOAD_READ_TIMEOUT", TimeSpan.Zero, EnvVarParseMode.FromSeconds);

    internal static readonly EnvVar<string> SnowflakeHome = new("SNOWFLAKE_HOME", string.Empty);
    internal static readonly EnvVar<string> DefaultConnectionName = new("SNOWFLAKE_DEFAULT_CONNECTION_NAME", "default");
    internal static readonly EnvVar<string> WifEndpoint = new("IDENTITY_ENDPOINT", string.Empty);
    internal static readonly EnvVar<string> WifHeader = new("IDENTITY_HEADER", string.Empty);
    internal static readonly EnvVar<string> WifClientId = new("MANAGED_IDENTITY_CLIENT_ID", string.Empty);
    internal static readonly EnvVar<string> RunningInsideSpcs = new("SNOWFLAKE_RUNNING_INSIDE_SPCS", string.Empty);
    internal static readonly EnvVar<string> ClientConfigFile = new("SF_CLIENT_CONFIG_FILE", string.Empty);
    internal static readonly EnvVar<string> TemporaryCredentialDir = new("SF_TEMPORARY_CREDENTIAL_CACHE_DIR", string.Empty);
    internal static readonly EnvVar<string> CommonCacheDirectory = new("XDG_CACHE_HOME", string.Empty);
    internal static readonly EnvVar<string> Home = new("HOME", string.Empty);
    internal static readonly EnvVar<string> TlsCiphers = new("SNOWFLAKE_TLS_CIPHERS", string.Empty);
    // Read only from the process environment - never from the DSN, connection parameters or configuration
    // files - so connection configuration cannot influence the allowlist (SnowflakeHost.IsSnowflakeHostForWorkloadIdentity).
    // Entries are additive: they extend the recognized-host list and cannot disable it.
    internal static readonly EnvVar<string> WifAllowedHostSuffixes = new("SNOWFLAKE_WIF_ALLOWED_HOST_SUFFIXES", string.Empty);

    // Platform detection env vars
    internal static readonly EnvVar<string> LambdaTaskRoot = new("LAMBDA_TASK_ROOT", string.Empty);
    internal static readonly EnvVar<string> GithubActions = new("GITHUB_ACTIONS", string.Empty);
    internal static readonly EnvVar<string> FunctionsWorkerRuntime = new("FUNCTIONS_WORKER_RUNTIME", string.Empty);
    internal static readonly EnvVar<string> FunctionsExtensionVersion = new("FUNCTIONS_EXTENSION_VERSION", string.Empty);
    internal static readonly EnvVar<string> AzureWebJobsStorage = new("AzureWebJobsStorage", string.Empty);
    internal static readonly EnvVar<string> KService = new("K_SERVICE", string.Empty);
    internal static readonly EnvVar<string> KRevision = new("K_REVISION", string.Empty);
    internal static readonly EnvVar<string> KConfiguration = new("K_CONFIGURATION", string.Empty);
    internal static readonly EnvVar<string> CloudRunJob = new("CLOUD_RUN_JOB", string.Empty);
    internal static readonly EnvVar<string> CloudRunExecution = new("CLOUD_RUN_EXECUTION", string.Empty);
}

