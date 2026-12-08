using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Moq;
using Snowflake.Data.Client;
using Snowflake.Data.Configuration;
using Snowflake.Data.Core;
using Snowflake.Data.Core.FileTransfer;
using Snowflake.Data.Core.Tools;
using Snowflake.Data.Tests.Util;
using Xunit;

namespace Snowflake.Data.Tests.UnitTests;

[CollectionDefinition(nameof(LocalFsStageRenewalWiremockFixture), DisableParallelization = true)]
public sealed class LocalFsStageRenewalWiremockFixture : ICollectionFixture<LocalFsStageRenewalWiremockFixture>, IDisposable
{
    internal readonly IWiremockRunner Runner;

    public LocalFsStageRenewalWiremockFixture()
    {
        Runner = SkipConditionEvaluator.Evaluate(SkipCondition.SkipOnJenkins).ShouldSkip
            ? new Mock<IWiremockRunner>().Object
            : WiremockRunner.NewWiremock();
    }

    public void Dispose() => Runner.Stop();
}

// A credential renewal re-runs the PUT/GET resolution. The renewed stage must pass the same
// LOCAL_FS opt-in check as the initial one. Flow: GCS presigned download -> 401 -> renewal
// returns a LOCAL_FS stage.
[Collection(nameof(LocalFsStageRenewalWiremockFixture))]
public sealed class LocalFsStageRenewalWiremockTest : IDisposable
{
    private const string RenewalQueryId = "renewed-local-fs-query-id";
    private const string StageFileName = "renewal_test.txt";
    private static readonly string s_loginMapping = Path.Combine("wiremock", "PutGcsStageResolution", "login_success.json");
    private static readonly string s_renewalMapping = Path.Combine("wiremock", "LocalFsStageRenewal", "gcs_download_renews_to_local_fs.json");

    private readonly IWiremockRunner _runner;
    private readonly string _localLocation = Path.Combine(Path.GetTempPath(), $"local_fs_renewal_{Guid.NewGuid():N}");
    private readonly Mock<IEnvironmentFacade> _environmentFacade = new();

    public LocalFsStageRenewalWiremockTest(LocalFsStageRenewalWiremockFixture fixture)
    {
        _runner = fixture.Runner;
        _runner.ResetMapping();
        _environmentFacade.Setup(e => e.GetBool(EnvVars.EnableLocalFsStage)).Returns(false);
    }

    public void Dispose()
    {
        if (Directory.Exists(_localLocation))
            Directory.Delete(_localLocation, recursive: true);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestThatRenewedLocalFsStageIsRefusedWhenNotEnabled()
    {
        // Arrange
        using var conn = await OpenConnectionAsync().ConfigureAwait(false);
        var agent = new SFFileTransferAgent(GetQuery(), conn.SfSession, GcsDownloadResponseData(), _environmentFacade.Object);

        // Act
        var ex = Assert.Throws<SnowflakeDbException>(() => agent.Execute());

        // Assert
        SnowflakeDbExceptionAssert.HasErrorCode(ex, SFError.IO_ERROR_ON_GETPUT_COMMAND);
        var parallelTransferError = Assert.IsType<AggregateException>(ex.InnerException);
        var refusal = Assert.IsType<SnowflakeDbException>(Assert.Single(parallelTransferError.InnerExceptions));
        await AssertRefusedAfterRenewalAsync(refusal).ConfigureAwait(false);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestThatRenewedLocalFsStageIsRefusedAsyncWhenNotEnabled()
    {
        // Arrange
        using var conn = await OpenConnectionAsync().ConfigureAwait(false);
        var agent = new SFFileTransferAgent(GetQuery(), conn.SfSession, GcsDownloadResponseData(), _environmentFacade.Object);

        // Act
        var ex = await Assert.ThrowsAsync<SnowflakeDbException>(() => agent.ExecuteAsync(CancellationToken.None)).ConfigureAwait(false);

        // Assert
        await AssertRefusedAfterRenewalAsync(ex).ConfigureAwait(false);
    }

    private async Task<SnowflakeDbConnection> OpenConnectionAsync()
    {
        _runner.AddMappings(s_loginMapping);
        _runner.AddMappings(s_renewalMapping, new StringTransformations()
            .ThenTransform("{{stageFileName}}", StageFileName)
            .ThenTransform("{{localLocation}}", _localLocation.Replace("\\", "\\\\"))
            .ThenTransform("{{renewalQueryId}}", RenewalQueryId));

        var conn = new SnowflakeDbConnection();
        conn.ConnectionString = new StringBuilder()
            .Append("account=testaccount;")
            .Append("user=test;")
            .Append("password=test;")
            .Append($"host={WiremockRunner.Host};")
            .Append($"port={WiremockRunner.DefaultHttpPort};")
            .Append("scheme=http;")
            .Append("poolingEnabled=false;")
            .ToString();
        await conn.OpenAsync().ConfigureAwait(false);
        return conn;
    }

    private string GetQuery() => $"GET @~/{StageFileName} file://{_localLocation}";

    private PutGetResponseData GcsDownloadResponseData()
    {
        var downloadUrl = $"{_runner.WiremockBaseHttpUrl}/fake-gcs-download";
        return new PutGetResponseData
        {
            command = CommandTypes.DOWNLOAD.ToString(),
            src_locations = new List<string> { StageFileName },
            localLocation = _localLocation,
            presignedUrls = new List<string> { downloadUrl },
            parallel = 1,
            overwrite = true,
            encryptionMaterial = new List<PutGetEncryptionMaterial>(),
            queryId = "initial-gcs-query-id",
            stageInfo = new PutGetStageInfo
            {
                locationType = "GCS",
                location = "gcs-bucket/path/",
                presignedUrl = downloadUrl,
                stageCredentials = new Dictionary<string, string>(),
                region = "us-central1"
            }
        };
    }

    private async Task AssertRefusedAfterRenewalAsync(SnowflakeDbException ex)
    {
        SnowflakeDbExceptionAssert.HasErrorCode(ex, SFError.LOCAL_FS_STAGE_DISABLED);
        Assert.Equal(RenewalQueryId, ex.QueryId);
        Assert.Contains(EnvVars.EnableLocalFsStage.Name, ex.Message);

        var downloads = await _runner.GetWiremockRequestsToAsync("/fake-gcs-download", "GET").ConfigureAwait(false);
        Assert.Single(downloads);
    }
}
