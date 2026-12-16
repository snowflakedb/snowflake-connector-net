using System;
using Xunit;
using Snowflake.Data.Core;
using Snowflake.Data.Core.FileTransfer.StorageClient;
using Snowflake.Data.Core.FileTransfer;
using System.Collections.Generic;
using Amazon.S3;
using Snowflake.Data.Tests.Mock;
using System.Threading.Tasks;
using Amazon;
using System.Threading;
using System.IO;
using Moq;
using Amazon.S3.Model;
using Snowflake.Data.Tests.Util;

namespace Snowflake.Data.Tests.UnitTests;

public sealed class SFS3ClientTest
{
    private string TestNameWithWorker => GetType().Name + "_" + Thread.CurrentThread.ManagedThreadId;
    // Mock data for file metadata
    private const string Endpoint = "[www.mockEndPoint.com]";

    private const string AwsKeyId = "MOCK_AWS_KEY_ID";
    private const string AwsSecretKey = "MOCK_AWS_SECRET_KEY";
    private const string AwsToken = "MOCK_AWS_TOKEN";
    private const string AwsID = "MOCK_AWS_ID";
    private const string AwsKey = "MOCK_AWS_KEY";

    private const string LocationStage = "mock-customer-stage";
    private const string LocationId = "mock-id";
    private const string LocationTables = "tables";
    private const string LocationKey = "mock-key";
    private const string LocationPath = LocationTables + "/" + LocationKey + "/";
    private const string Location = LocationStage + "/" + LocationId + "/" + LocationPath;

    private const string Region = "us-west-2";

    private readonly Dictionary<string, string> _stageCredentials = new()
    {
        {"AWS_KEY_ID", AwsKeyId},
        {"AWS_SECRET_KEY", AwsSecretKey},
        {"AWS_TOKEN", AwsToken},
        {"AWS_ID", AwsID},
        {"AWS_KEY", AwsKey}
    };

    private readonly ProxyCredentials _proxyCredentials = new()
    {
        ProxyHost = "proxyHost",
        ProxyPort = 8080,
        ProxyUser = "proxyUser",
        ProxyPassword = "proxyPassword"
    };

    // Settings for mock client
    private const int MaxRetry = 0;
    private const int Parallel = 0;

    // File name for download tests
    [ThreadStatic] private static string t_downloadFileName;

    // Token for async tests
    private readonly CancellationToken _cancellationToken;

    // Mock upload file size
    private const int UploadFileSize = 9999;

    // The mock client and metadata
    private SFS3Client _client;
    private SFFileMetadata _fileMetadata;
    private readonly AmazonS3Config _clientConfig;

    public SFS3ClientTest()
    {
        t_downloadFileName = TestNameWithWorker + "_mockFileName.txt";

        _fileMetadata = new SFFileMetadata()
        {
            stageInfo = new PutGetStageInfo()
            {
                endPoint = Endpoint,
                location = Location,
                locationType = SFRemoteStorageUtil.S3_FS,
                path = LocationPath,
                presignedUrl = null,
                region = Region,
                stageCredentials = _stageCredentials,
                storageAccount = null
            }
        };

        _clientConfig = new AmazonS3Config();
        _clientConfig.RegionEndpoint = RegionEndpoint.GetBySystemName(_fileMetadata.stageInfo.region);

        _cancellationToken = new CancellationToken();
    }

    [SFFact]
    public void TestExtractBucketNameAndPath()
    {
        // Arrange
        var mockAmazonS3Client = new Mock<AmazonS3Client>(AwsKeyId, AwsSecretKey, AwsToken, _clientConfig);
        _client = new SFS3Client(_fileMetadata.stageInfo, MaxRetry, Parallel, _proxyCredentials, mockAmazonS3Client.Object);
        _fileMetadata.client = _client;
        // Split LOCATION based on the first '/' character
        var bucketAndKey = Location.Split(new[] { '/' }, 2);

        // Act
        var location = _client.ExtractBucketNameAndPath(_fileMetadata.stageInfo.location);

        // Assert
        Assert.Equal(bucketAndKey[0], location.bucket);
        Assert.Equal(bucketAndKey[1], location.key);
    }

    [SFTheory]
    [InlineData(MockS3Client.AwsStatusOk, 1)]
    [InlineData(SFS3Client.EXPIRED_TOKEN, 5)]
    [InlineData(SFS3Client.NO_SUCH_KEY, 7)]
    [InlineData(MockS3Client.AwsStatusError, 0)] // Any error that isn't the above will return ResultStatus.ERROR
    [InlineData("", 0)] // For non-AWS exception will return ResultStatus.ERROR
    public void TestGetFileHeader(string awsStatusCode, int expectedResultStatus)
    {
        // Arrange
        var mockAmazonS3Client = new Mock<AmazonS3Client>(AwsKeyId, AwsSecretKey, AwsToken, _clientConfig);
        mockAmazonS3Client.Setup(client => client.GetObjectMetadataAsync(It.IsAny<GetObjectMetadataRequest>(), It.IsAny<CancellationToken>()))
            .Returns(() => MockS3Client.CreateResponseForGetFileHeader(awsStatusCode, false));
        _client = new SFS3Client(_fileMetadata.stageInfo, MaxRetry, Parallel, _proxyCredentials, mockAmazonS3Client.Object);
        _fileMetadata.client = _client;

        // Act
        var fileHeader = _client.GetFileHeader(_fileMetadata);

        // Assert
        AssertForGetFileHeaderTests(expectedResultStatus, fileHeader);
    }

    [SFTheory]
    [InlineData(MockS3Client.AwsStatusOk, 1)]
    [InlineData(SFS3Client.EXPIRED_TOKEN, 5)]
    [InlineData(SFS3Client.NO_SUCH_KEY, 7)]
    [InlineData(MockS3Client.AwsStatusError, 0)] // Any error that isn't the above will return ResultStatus.ERROR
    [InlineData("", 0)] // For non-AWS exception will return ResultStatus.ERROR
    public async Task TestGetFileHeaderAsync(string awsStatusCode, int expectedResultStatus)
    {
        // Arrange
        var mockAmazonS3Client = new Mock<AmazonS3Client>(AwsKeyId, AwsSecretKey, AwsToken, _clientConfig);
        mockAmazonS3Client.Setup(client => client.GetObjectMetadataAsync(It.IsAny<GetObjectMetadataRequest>(), It.IsAny<CancellationToken>()))
            .Returns(() => MockS3Client.CreateResponseForGetFileHeader(awsStatusCode, true));
        _client = new SFS3Client(_fileMetadata.stageInfo, MaxRetry, Parallel, _proxyCredentials, mockAmazonS3Client.Object);
        _fileMetadata.client = _client;

        // Act
        var fileHeader = await _client.GetFileHeaderAsync(_fileMetadata, _cancellationToken).ConfigureAwait(false);

        // Assert
        AssertForGetFileHeaderTests(expectedResultStatus, fileHeader);
    }

    private void AssertForGetFileHeaderTests(int expectedResultStatusInt, FileHeader fileHeader)
    {
        var expectedResultStatus = (ResultStatus)expectedResultStatusInt;
        if (expectedResultStatus == ResultStatus.UPLOADED)
        {
            Assert.Equal(MockS3Client.ContentLength, fileHeader.contentLength);
            Assert.Equal(MockS3Client.SfcDigest, fileHeader.digest);
            Assert.Equal(MockS3Client.AmzIV, fileHeader.encryptionMetadata.iv);
            Assert.Equal(MockS3Client.AmzKey, fileHeader.encryptionMetadata.key);
            Assert.Equal(MockS3Client.AmzMatdesc, fileHeader.encryptionMetadata.matDesc);
        }
        else
        {
            Assert.Null(fileHeader);
        }

        Assert.Equal(expectedResultStatus.ToString(), _fileMetadata.resultStatus);
    }

    [SFTheory]
    [InlineData(MockS3Client.AwsStatusOk, 1)]
    [InlineData(SFS3Client.EXPIRED_TOKEN, 5)]
    [InlineData(MockS3Client.AwsStatusError, 8)] // Any error that isn't the above will return ResultStatus.NEED_RETRY
    [InlineData("", 8)] // For non-AWS exception will return ResultStatus.NEED_RETRY
    public void TestUploadFile(string awsStatusCode, int expectedResultStatus)
    {
        // Arrange
        var mockAmazonS3Client = new Mock<AmazonS3Client>(AwsKeyId, AwsSecretKey, AwsToken, _clientConfig);
        mockAmazonS3Client.Setup(client => client.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>()))
            .Returns(() => MockS3Client.CreateResponseForUploadFile(awsStatusCode, false));
        _client = new SFS3Client(_fileMetadata.stageInfo, MaxRetry, Parallel, _proxyCredentials, mockAmazonS3Client.Object);
        _fileMetadata.client = _client;
        _fileMetadata.uploadSize = UploadFileSize;

        // Act
        _client.UploadFile(_fileMetadata, new MemoryStream(), new SFEncryptionMetadata()
        {
            iv = MockS3Client.AmzIV,
            key = MockS3Client.AmzKey,
            matDesc = MockS3Client.AmzMatdesc
        });

        // Assert
        AssertForUploadFileTests(expectedResultStatus);
    }

    [SFFact]
    public void TestAppendHttpsToEndpoint()
    {
        // Arrange
        var amazonS3Client = new AmazonS3Config();
        var endpoint = "endpointWithNoHttps.com";
        var expectedEndpoint = "https://endpointWithNoHttps.com/";

        // ACT
        SFS3Client.SetCommonClientConfig(amazonS3Client, string.Empty, endpoint, 1, 0);

        // Assert
        Assert.Equal(expectedEndpoint, amazonS3Client.ServiceURL);
    }

    [SFFact]
    public void TestAppendHttpsToEndpointWithBrackets()
    {
        // Arrange
        var amazonS3Client = new AmazonS3Config();
        var endpoint = "[endpointWithNoHttps.com]";
        var expectedEndpoint = "https://endpointWithNoHttps.com/";

        // ACT
        SFS3Client.SetCommonClientConfig(amazonS3Client, string.Empty, endpoint, 1, 0);

        // Assert
        Assert.Equal(expectedEndpoint, amazonS3Client.ServiceURL);
    }

    [SFFact]
    public void TestServiceUrlIsSetWhenEndpointAndRegionAreProvided()
    {
        // Arrange
        var amazonS3Client = new AmazonS3Config();
        var endpoint = "endpointWithNoHttps.com";
        var expectedEndpoint = "https://endpointWithNoHttps.com/";
        var mockRegion = "fakeRegion";

        // ACT
        SFS3Client.SetCommonClientConfig(amazonS3Client, mockRegion, endpoint, 1, 0);

        // Assert
        Assert.Equal(expectedEndpoint, amazonS3Client.ServiceURL);
        Assert.Null(amazonS3Client.RegionEndpoint);
    }

    [SFFact]
    public void TestRegionEndpointIsSetWhenOnlyRegionIsProvided()
    {
        // Arrange
        var amazonS3Client = new AmazonS3Config();
        var expectedRegionEndpoint = RegionEndpoint.USEast2;
        var region = expectedRegionEndpoint.SystemName;

        // ACT
        SFS3Client.SetCommonClientConfig(amazonS3Client, region, string.Empty, 1, 0);

        // Assert
        Assert.Equal(expectedRegionEndpoint, amazonS3Client.RegionEndpoint);
        Assert.Null(amazonS3Client.ServiceURL);
    }

    [SFTheory]
    [InlineData(MockS3Client.AwsStatusOk, 1)]
    [InlineData(SFS3Client.EXPIRED_TOKEN, 5)]
    [InlineData(MockS3Client.AwsStatusError, 8)] // Any error that isn't the above will return ResultStatus.NEED_RETRY
    [InlineData("", 8)] // For non-AWS exception will return ResultStatus.NEED_RETRY
    public async Task TestUploadFileAsync(string awsStatusCode, int expectedResultStatus)
    {
        // Arrange
        var mockAmazonS3Client = new Mock<AmazonS3Client>(AwsKeyId, AwsSecretKey, AwsToken, _clientConfig);
        mockAmazonS3Client.Setup(client => client.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>()))
            .Returns(() => MockS3Client.CreateResponseForUploadFile(awsStatusCode, true));
        _client = new SFS3Client(_fileMetadata.stageInfo, MaxRetry, Parallel, _proxyCredentials, mockAmazonS3Client.Object);
        _fileMetadata.client = _client;
        _fileMetadata.uploadSize = UploadFileSize;

        // Act
        await _client.UploadFileAsync(_fileMetadata, new MemoryStream(), new SFEncryptionMetadata()
        {
            iv = MockS3Client.AmzIV,
            key = MockS3Client.AmzKey,
            matDesc = MockS3Client.AmzMatdesc
        },
            _cancellationToken).ConfigureAwait(false);

        // Assert
        AssertForUploadFileTests(expectedResultStatus);
    }

    [SFTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TestFailedUploadIsRetriedOnOpenStreamAndReportsS3Error(bool isAsync)
    {
        // Arrange
        const int DriverMaxRetry = 5;
        var requests = new List<PutObjectRequest>();
        var mockAmazonS3Client = new Mock<AmazonS3Client>(AwsKeyId, AwsSecretKey, AwsToken, _clientConfig);
        mockAmazonS3Client.Setup(client => client.PutObjectAsync(It.IsAny<PutObjectRequest>(), It.IsAny<CancellationToken>()))
            .Callback<PutObjectRequest, CancellationToken>((request, _) =>
            {
                requests.Add(request);
                // The AWS SDK closes the request body after each attempt unless AutoCloseStream is false.
                if (request.AutoCloseStream)
                {
                    request.InputStream.Dispose();
                }
            })
            .Returns(() => MockS3Client.CreateResponseForUploadFile(MockS3Client.AwsStatusError, isAsync));
        _client = new SFS3Client(_fileMetadata.stageInfo, MaxRetry, Parallel, _proxyCredentials, mockAmazonS3Client.Object);
        _fileMetadata.client = _client;
        _fileMetadata.overwrite = true;
        _fileMetadata.memoryStream = new BorrowedMemoryStream(new MemoryStream(new byte[] { 1, 2, 3 }), true);

        // Act
        var exception = isAsync
            ? await Assert.ThrowsAsync<AmazonS3Exception>(() => SFRemoteStorageUtil.UploadOneFileAsync(_fileMetadata, _cancellationToken)).ConfigureAwait(false)
            : Assert.Throws<AmazonS3Exception>(() => SFRemoteStorageUtil.UploadOneFile(_fileMetadata));

        // Assert
        Assert.Equal(MockS3Client.S3ErrorMessage, exception.Message);
        Assert.Equal(DriverMaxRetry, requests.Count);
        Assert.All(requests, request => Assert.False(request.UseChunkEncoding));
    }

    private void AssertForUploadFileTests(int expectedResultStatusInt)
    {
        var expectedResultStatus = (ResultStatus)expectedResultStatusInt;
        if (expectedResultStatus == ResultStatus.UPLOADED)
        {
            Assert.Equal(_fileMetadata.uploadSize, _fileMetadata.destFileSize);
        }

        Assert.Equal(expectedResultStatus.ToString(), _fileMetadata.resultStatus);
    }

    [SFTheory]
    [InlineData(MockS3Client.AwsStatusOk, 2)]
    [InlineData(SFS3Client.EXPIRED_TOKEN, 5)]
    [InlineData(MockS3Client.AwsStatusError, 8)] // Any error that isn't the above will return ResultStatus.NEED_RETRY
    [InlineData("", 8)] // For non-AWS exception will return ResultStatus.NEED_RETRY
    public void TestDownloadFile(string awsStatusCode, int expectedResultStatus)
    {
        // Arrange
        var mockAmazonS3Client = new Mock<AmazonS3Client>(AwsKeyId, AwsSecretKey, AwsToken, _clientConfig);
        mockAmazonS3Client.Setup(client => client.GetObjectAsync(It.IsAny<GetObjectRequest>(), It.IsAny<CancellationToken>()))
            .Returns(() => MockS3Client.CreateResponseForDownloadFile(awsStatusCode, false));
        _client = new SFS3Client(_fileMetadata.stageInfo, MaxRetry, Parallel, _proxyCredentials, mockAmazonS3Client.Object);
        _fileMetadata.client = _client;

        // Act
        _client.DownloadFile(_fileMetadata, t_downloadFileName, Parallel);

        // Assert
        AssertForDownloadFileTests(expectedResultStatus);
    }

    [SFTheory]
    [InlineData(MockS3Client.AwsStatusOk, 2)]
    [InlineData(SFS3Client.EXPIRED_TOKEN, 5)]
    [InlineData(MockS3Client.AwsStatusError, 8)] // Any error that isn't the above will return ResultStatus.NEED_RETRY
    [InlineData("", 8)] // For non-AWS exception will return ResultStatus.NEED_RETRY
    public async Task TestDownloadFileAsync(string awsStatusCode, int expectedResultStatus)
    {
        // Arrange
        var mockAmazonS3Client = new Mock<AmazonS3Client>(AwsKeyId, AwsSecretKey, AwsToken, _clientConfig);
        mockAmazonS3Client.Setup(client => client.GetObjectAsync(It.IsAny<GetObjectRequest>(), It.IsAny<CancellationToken>()))
            .Returns(() => MockS3Client.CreateResponseForDownloadFile(awsStatusCode, true));
        _client = new SFS3Client(_fileMetadata.stageInfo, MaxRetry, Parallel, _proxyCredentials, mockAmazonS3Client.Object);
        _fileMetadata.client = _client;

        // Act
        await _client.DownloadFileAsync(_fileMetadata, t_downloadFileName, Parallel, _cancellationToken).ConfigureAwait(false);

        // Assert
        AssertForDownloadFileTests(expectedResultStatus);
    }

    [SFFact]
    public void TestEncryptionMetadataReadingIsCaseInsensitive()
    {
        // arrange
        var mockAmazonS3Client = new Mock<AmazonS3Client>(AwsKeyId, AwsSecretKey, AwsToken, _clientConfig);
        _client = new SFS3Client(_fileMetadata.stageInfo, MaxRetry, Parallel, _proxyCredentials, mockAmazonS3Client.Object);
        var response = new GetObjectMetadataResponse();
        response.Metadata.Add(SFS3Client.AMZ_IV.ToUpper(), "initVector");
        response.Metadata.Add(SFS3Client.AMZ_KEY.ToUpper(), "key");
        response.Metadata.Add(SFS3Client.AMZ_MATDESC.ToUpper(), "description");
        response.Metadata.Add(SFS3Client.SFC_DIGEST.ToUpper(), "something");

        // act
        var fileHeader = SFS3Client.HandleFileHeaderResponse(ref _fileMetadata, response);

        // assert
        Assert.Equal(nameof(ResultStatus.UPLOADED), _fileMetadata.resultStatus);
        Assert.Equal("something", fileHeader.digest);
        Assert.Equal("initVector", fileHeader.encryptionMetadata.iv);
        Assert.Equal("key", fileHeader.encryptionMetadata.key);
        Assert.Equal("description", fileHeader.encryptionMetadata.matDesc);
    }

    [SFFact]
    public void TestReadingMetadataSucceedsWithoutSfcDigest()
    {
        // arrange
        var mockAmazonS3Client = new Mock<AmazonS3Client>(AwsKeyId, AwsSecretKey, AwsToken, _clientConfig);
        _client = new SFS3Client(_fileMetadata.stageInfo, MaxRetry, Parallel, _proxyCredentials, mockAmazonS3Client.Object);
        var response = new GetObjectMetadataResponse();
        response.Metadata.Add(SFS3Client.AMZ_IV, "initVector");
        response.Metadata.Add(SFS3Client.AMZ_KEY, "key");
        response.Metadata.Add(SFS3Client.AMZ_MATDESC, "description");

        // act
        var fileHeader = SFS3Client.HandleFileHeaderResponse(ref _fileMetadata, response);

        // assert
        Assert.Equal(nameof(ResultStatus.UPLOADED), _fileMetadata.resultStatus);
        Assert.Null(fileHeader.digest);
        Assert.Equal("initVector", fileHeader.encryptionMetadata.iv);
        Assert.Equal("key", fileHeader.encryptionMetadata.key);
        Assert.Equal("description", fileHeader.encryptionMetadata.matDesc);
    }

    private void AssertForDownloadFileTests(int expectedResultStatusInt)
    {
        var expectedResultStatus = (ResultStatus)expectedResultStatusInt;
        if (expectedResultStatus == ResultStatus.DOWNLOADED)
        {
            var text = File.ReadAllText(t_downloadFileName);
            Assert.Equal(MockS3Client.S3FileContent, text);
            File.Delete(t_downloadFileName);
        }

        Assert.Equal(expectedResultStatus.ToString(), _fileMetadata.resultStatus);
    }
}
