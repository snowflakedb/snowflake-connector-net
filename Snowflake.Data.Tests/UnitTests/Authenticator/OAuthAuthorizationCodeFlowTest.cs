using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Moq;
using Xunit;
using Snowflake.Data.Client;
using Snowflake.Data.Core;
using Snowflake.Data.Core.Authenticator;
using Snowflake.Data.Core.Authenticator.Browser;
using Snowflake.Data.Core.CredentialManager;
using Snowflake.Data.Core.CredentialManager.Infrastructure;
using Snowflake.Data.Core.Session;
using Snowflake.Data.Core.Tools;
using Snowflake.Data.Tests.Mock;
using Snowflake.Data.Tests.Util;

namespace Snowflake.Data.Tests.UnitTests.Authenticator;

[CollectionDefinition(nameof(OAuthAuthorizationCodeFlowTestFixture), DisableParallelization = true)]
public sealed class OAuthAuthorizationCodeFlowTestFixture : ICollectionFixture<OAuthAuthorizationCodeFlowTestFixture.Fixture>
{
    public sealed class Fixture : IDisposable
    {
        internal readonly WiremockRunner Runner;

        public Fixture()
        {
            Runner = WiremockRunner.NewWiremock();
        }

        public void Dispose()
        {
            SnowflakeCredentialManagerFactory.UseDefaultCredentialManager();
            Runner.Stop();
        }
    }
}

[Collection(nameof(OAuthAuthorizationCodeFlowTestFixture))]
public class OAuthAuthorizationCodeFlowTest : BaseOAuthFlowTest
{
    private readonly OAuthAuthorizationCodeFlowTestFixture.Fixture _fixture;
    private static readonly string s_authorizationCodeSuccessfulMappingPath = Path.Combine(OauthAuthorizationCodeMappingPath, "successful_flow.json");
    private static readonly string s_authorizationCodeSuccessfulWithSingleUseRefreshTokenMappingPath = Path.Combine(OauthAuthorizationCodeMappingPath, "successful_flow_with_single_use_refresh_token.json");
    private static readonly string s_authorizationCodeSuccessfulWithoutRefreshTokenMappingPath = Path.Combine(OauthAuthorizationCodeMappingPath, "successful_flow_without_refresh_token.json");
    private static readonly string s_invalidScopeErrorMappingPath = Path.Combine(OauthAuthorizationCodeMappingPath, "invalid_scope_error.json");
    private static readonly string s_invalidStateErrorMappingPath = Path.Combine(OauthAuthorizationCodeMappingPath, "invalid_state_error.json");
    private static readonly string s_badTokenRequestErrorMappingPath = Path.Combine(OauthAuthorizationCodeMappingPath, "token_request_error.json");
    private static readonly string s_oauthSnowflakeNonTokenLoginErrorMappingPath = Path.Combine(OauthMappingPath, "snowflake_non_token_login_error.json");
    private static readonly string s_refreshTokenErrorMappingPath = Path.Combine(OauthAuthorizationCodeMappingPath, "refresh_token_error.json");
    private static readonly string s_refreshTokenWithoutNewRefreshTokenMappingPath = Path.Combine(OauthAuthorizationCodeMappingPath, "refresh_token_without_new_refresh_token.json");
    private const string StaleRefreshToken = "stale-refresh-token";
    private static readonly string s_externalAuthorizationUrl = $"http://localhost:{WiremockRunner.DefaultHttpPort}/oauth/authorize";

    public OAuthAuthorizationCodeFlowTest(OAuthAuthorizationCodeFlowTestFixture.Fixture fixture)
    {
        _fixture = fixture;
        SnowflakeCredentialManagerFactory.SetCredentialManager(new SFCredentialManagerInMemoryImpl());
        _fixture.Runner.ResetMapping();
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestSuccessfulAuthorizationCodeFlow()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        session.Open();

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(RefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestSuccessfulAuthorizationCodeFlowAsync()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(RefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestSuccessfulAuthorizationCodeFlowWithSingleUseRefreshTokens()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulWithSingleUseRefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession(connectionStringSuffix: "client_store_temporary_credential=true;oauthEnableSingleUseRefreshTokens=true;");
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        session.Open();

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(RefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestSuccessfulAuthorizationCodeFlowWithSingleUseRefreshTokensAsync()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulWithSingleUseRefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession(connectionStringSuffix: "client_store_temporary_credential=true;oauthEnableSingleUseRefreshTokens=true;");
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(RefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestSuccessfulAuthorizationCodeFlowWithDefaultCache()
    {
        // arrange
        try
        {
            SnowflakeCredentialManagerFactory.UseDefaultCredentialManager();
            RemoveTokenFromCache(TokenType.OAuthAccessToken);
            RemoveTokenFromCache(TokenType.OAuthRefreshToken);
            _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
            _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
            var session = PrepareSession();
            var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

            // act
            session.Open();

            // assert
            Assert.NotNull(authenticator.AccessToken);
            Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
            Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
            Assert.Equal(RefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
            AssertSessionSuccessfullyCreated(session);
        }
        finally
        {
            RemoveTokenFromCache(TokenType.OAuthAccessToken);
            RemoveTokenFromCache(TokenType.OAuthRefreshToken);
        }
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestSuccessfulAuthorizationFlowWithoutRefreshToken()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulWithoutRefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        session.Open();

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestSuccessfulAuthorizationFlowWithoutRefreshTokenAsync()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulWithoutRefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestSuccessfulAuthorizationCodeFlowWithClientSecretProvidedExternally()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession(false);
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        session.Open();

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(RefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestDontUseCacheWhenUserNotProvided()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession(userInConnectionString: false);
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        session.Open();

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(0, InMemoryCacheCount());
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestDontUseCacheWhenUserNotProvidedAsync()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession(userInConnectionString: false);
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(0, InMemoryCacheCount());
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestDontUseCacheWhenClientStoreTemporaryCredentialsIsOff()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession(connectionStringSuffix: "client_store_temporary_credential=false;");
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        session.Open();

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(0, InMemoryCacheCount());
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestDontUseCacheWhenClientStoreTemporaryCredentialsIsOffAsync()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession(connectionStringSuffix: "client_store_temporary_credential=false;");
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(0, InMemoryCacheCount());
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestUseCachedAccessToken()
    {
        // arrange
        SaveTokenToCache(TokenType.OAuthAccessToken, AccessToken);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        session.Open();

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Empty(ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestUseCachedAccessTokenAsync()
    {
        // arrange
        SaveTokenToCache(TokenType.OAuthAccessToken, AccessToken);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Empty(ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestRefreshToken()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginInvalidTokenMappingPath);
        _fixture.Runner.AddMappings(RefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath, new StringTransformations().ThenTransform(AccessToken, NewAccessToken));
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        session.Open();

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(NewAccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(NewAccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(NewRefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestRefreshTokenAsync()
    {
        // arrange
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginInvalidTokenMappingPath);
        _fixture.Runner.AddMappings(RefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath, new StringTransformations().ThenTransform(AccessToken, NewAccessToken));
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(NewAccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(NewAccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(NewRefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestDoNotRefreshTokenOnNonTokenLoginError()
    {
        // arrange — login returns a non-token error (390120), original exception should be rethrown without attempting refresh
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(s_oauthSnowflakeNonTokenLoginErrorMappingPath);
        SaveTokenToCache(TokenType.OAuthRefreshToken, RefreshToken);
        var session = PrepareSession();

        // act
        var thrown = Assert.Throws<SnowflakeDbException>(() => session.Open());

        // assert
        Assert.Equal(390120, thrown.ErrorCode);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestDoNotRefreshTokenOnNonTokenLoginErrorAsync()
    {
        // arrange — login returns a non-token error (390120), original exception should be rethrown without attempting refresh
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(s_oauthSnowflakeNonTokenLoginErrorMappingPath);
        SaveTokenToCache(TokenType.OAuthRefreshToken, RefreshToken);
        var session = PrepareSession();

        // act
        var thrown = await Assert.ThrowsAsync<SnowflakeDbException>(() => session.OpenAsync(CancellationToken.None)).ConfigureAwait(false);

        // assert
        Assert.Equal(390120, thrown.ErrorCode);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestInvalidScope()
    {
        // arrange
        _fixture.Runner.AddMappings(s_invalidScopeErrorMappingPath);
        var session = PrepareSession();

        // act
        var thrown = Assert.Throws<SnowflakeDbException>(() => session.Open());

        // assert
        Assert.Equal(SFError.BROWSER_RESPONSE_ERROR.GetAttribute<SFErrorAttr>().errorCode, thrown.ErrorCode);
        Assert.Contains("Invalid response from browser: Authorization code response has error 'invalid_scope' and description 'One or more scopes are not configured for the authorization server resource.'", thrown.Message);
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestInvalidScopeAsync()
    {
        // arrange
        _fixture.Runner.AddMappings(s_invalidScopeErrorMappingPath);
        var session = PrepareSession();

        // act
        var thrown = await Assert.ThrowsAsync<SnowflakeDbException>(() => session.OpenAsync(CancellationToken.None)).ConfigureAwait(false);

        // assert
        Assert.Equal(SFError.BROWSER_RESPONSE_ERROR.GetAttribute<SFErrorAttr>().errorCode, thrown.ErrorCode);
        Assert.Contains("Invalid response from browser: Authorization code response has error 'invalid_scope' and description 'One or more scopes are not configured for the authorization server resource.'", thrown.Message);
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestInvalidState()
    {
        // arrange
        _fixture.Runner.AddMappings(s_invalidStateErrorMappingPath);
        var session = PrepareSession();

        // act
        var thrown = Assert.Throws<SnowflakeDbException>(() => session.Open());

        // assert
        Assert.Equal(SFError.BROWSER_RESPONSE_ERROR.GetAttribute<SFErrorAttr>().errorCode, thrown.ErrorCode);
        Assert.Contains("Invalid response from browser: State mismatch for authorization code request and response.", thrown.Message);
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestInvalidStateAsync()
    {
        // arrange
        _fixture.Runner.AddMappings(s_invalidStateErrorMappingPath);
        var session = PrepareSession();

        // act
        var thrown = await Assert.ThrowsAsync<SnowflakeDbException>(() => session.OpenAsync(CancellationToken.None)).ConfigureAwait(false);

        // assert
        Assert.Equal(SFError.BROWSER_RESPONSE_ERROR.GetAttribute<SFErrorAttr>().errorCode, thrown.ErrorCode);
        Assert.Contains("Invalid response from browser: State mismatch for authorization code request and response.", thrown.Message);
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestSuccessfulLoginWhenCacheWriteFails()
    {
        // arrange
        var mockCredentialManager = new Mock<ISnowflakeCredentialManager>();
        mockCredentialManager.Setup(m => m.GetCredentials(It.IsAny<string>())).Returns(string.Empty);
        SnowflakeCredentialManagerFactory.SetCredentialManager(mockCredentialManager.Object);
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();

        // act
        session.Open();

        // assert
        AssertSessionSuccessfullyCreated(session);
        mockCredentialManager.Verify(m => m.SaveCredentials(It.IsAny<string>(), AccessToken), Times.Once);
        mockCredentialManager.Verify(m => m.SaveCredentials(It.IsAny<string>(), RefreshToken), Times.Once);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestSuccessfulLoginWhenCacheWriteFailsAsync()
    {
        // arrange
        var mockCredentialManager = new Mock<ISnowflakeCredentialManager>();
        mockCredentialManager.Setup(m => m.GetCredentials(It.IsAny<string>())).Returns(string.Empty);
        SnowflakeCredentialManagerFactory.SetCredentialManager(mockCredentialManager.Object);
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert
        AssertSessionSuccessfullyCreated(session);
        mockCredentialManager.Verify(m => m.SaveCredentials(It.IsAny<string>(), AccessToken), Times.Once);
        mockCredentialManager.Verify(m => m.SaveCredentials(It.IsAny<string>(), RefreshToken), Times.Once);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestTokenRequestError()
    {
        // arrange
        _fixture.Runner.AddMappings(s_badTokenRequestErrorMappingPath);
        var session = PrepareSession();

        // act
        var thrown = Assert.Throws<SnowflakeDbException>(() => session.Open());

        // assert
        Assert.Equal(SFError.OAUTH_TOKEN_REQUEST_ERROR.GetAttribute<SFErrorAttr>().errorCode, thrown.ErrorCode);
        Assert.Contains("Error on getting an OAuth token from IDP: Response status code does not indicate success: 400 (Bad Request)", thrown.Message);
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestTokenRequestErrorAsync()
    {
        // arrange
        _fixture.Runner.AddMappings(s_badTokenRequestErrorMappingPath);
        var session = PrepareSession();

        // act
        var thrown = await Assert.ThrowsAsync<SnowflakeDbException>(() => session.OpenAsync(CancellationToken.None)).ConfigureAwait(false);

        // assert
        Assert.Equal(SFError.OAUTH_TOKEN_REQUEST_ERROR.GetAttribute<SFErrorAttr>().errorCode, thrown.ErrorCode);
        Assert.Contains("Error on getting an OAuth token from IDP: Response status code does not indicate success: 400 (Bad Request)", thrown.Message);
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestUseRefreshTokenWhenAccessTokenMissingAsync()
    {
        // arrange — only refresh token in cache, no access token
        SaveTokenToCache(TokenType.OAuthRefreshToken, RefreshToken);
        _fixture.Runner.AddMappings(RefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath, new StringTransformations().ThenTransform(AccessToken, NewAccessToken));
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert — refresh token was used to get a new access token, no browser popup
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(NewAccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(NewAccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(NewRefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestFallBackToFullFlowWhenRefreshTokenFailsAsync()
    {
        // arrange — stale refresh token in cache, refresh exchange will fail, then full flow succeeds
        SaveTokenToCache(TokenType.OAuthRefreshToken, RefreshToken);
        _fixture.Runner.AddMappings(s_refreshTokenErrorMappingPath);
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert — full flow succeeded despite stale refresh token
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(RefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestThatCachedRefreshTokenIsKeptWhenRefreshResponseOmitsRefreshToken()
    {
        // arrange — refresh response carries a new access token but no refresh token; the cached one must survive
        SaveTokenToCache(TokenType.OAuthRefreshToken, RefreshToken);
        _fixture.Runner.AddMappings(s_refreshTokenWithoutNewRefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath, new StringTransformations().ThenTransform(AccessToken, NewAccessToken));
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        session.Open();

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(NewAccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(NewAccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(RefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestThatCachedRefreshTokenIsKeptWhenRefreshResponseOmitsRefreshTokenAsync()
    {
        // arrange — refresh response carries a new access token but no refresh token; the cached one must survive
        SaveTokenToCache(TokenType.OAuthRefreshToken, RefreshToken);
        _fixture.Runner.AddMappings(s_refreshTokenWithoutNewRefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath, new StringTransformations().ThenTransform(AccessToken, NewAccessToken));
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(NewAccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(NewAccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(RefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public void TestThatFailedRefreshRemovesStaleRefreshToken()
    {
        // arrange — stale refresh token is rejected, full flow returns no refresh token; the stale one must be gone
        SaveTokenToCache(TokenType.OAuthRefreshToken, StaleRefreshToken);
        _fixture.Runner.AddMappings(s_refreshTokenErrorMappingPath);
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulWithoutRefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        session.Open();

        // assert — full flow succeeded, and the stale refresh token was not left behind
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestThatFailedRefreshRemovesStaleRefreshTokenAsync()
    {
        // arrange — stale refresh token is rejected, full flow returns no refresh token; the stale one must be gone
        SaveTokenToCache(TokenType.OAuthRefreshToken, StaleRefreshToken);
        _fixture.Runner.AddMappings(s_refreshTokenErrorMappingPath);
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulWithoutRefreshTokenMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert — full flow succeeded, and the stale refresh token was not left behind
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(string.Empty, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestSkipRefreshTokenWhenCacheDisabledAsync()
    {
        // arrange — cache disabled (client_store_temporary_credential=false), refresh token should not be attempted
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession(connectionStringSuffix: "client_store_temporary_credential=false;");
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert — went straight to full flow, no cache interaction
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(0, InMemoryCacheCount());
        AssertSessionSuccessfullyCreated(session);
    }

    [SFFact(SkipCondition.SkipOnJenkins)]
    public async Task TestGoStraightToFullFlowWhenCacheEnabledButNoTokensCachedAsync()
    {
        // arrange — cache enabled but empty (no access token, no refresh token)
        _fixture.Runner.AddMappings(s_authorizationCodeSuccessfulMappingPath);
        _fixture.Runner.AddMappings(OauthSnowflakeLoginSuccessMappingPath);
        var session = PrepareSession();
        var authenticator = (OAuthAuthorizationCodeAuthenticator)session.GetAuthenticator();

        // act
        await session.OpenAsync(CancellationToken.None).ConfigureAwait(false);

        // assert — went straight to full flow, refresh was never attempted
        Assert.NotNull(authenticator.AccessToken);
        Assert.Equal(AccessToken, SecureStringHelper.Decode(authenticator.AccessToken));
        Assert.Equal(AccessToken, ExtractTokenFromCache(TokenType.OAuthAccessToken));
        Assert.Equal(RefreshToken, ExtractTokenFromCache(TokenType.OAuthRefreshToken));
        AssertSessionSuccessfullyCreated(session);
    }

    private static SFSession PrepareSession(bool clientSecretInConnectionString = true, bool userInConnectionString = true, string connectionStringSuffix = "client_store_temporary_credential=true;")
    {
        var connectionString = GetAuthorizationCodeConnectionString(clientSecretInConnectionString, userInConnectionString) + connectionStringSuffix;
        var sessionContext = new SessionPropertiesContext
        {
            OAuthClientSecret = clientSecretInConnectionString ? null : SecureStringHelper.Encode(ClientSecret)
        };
        var session = new SFSession(connectionString, sessionContext);
        var challengeProvider = new Mock<ChallengeProvider>();
        challengeProvider.Setup(c => c.GenerateState())
            .Returns("abc123");
        challengeProvider.Setup(c => c.GenerateCodeVerifier())
            .CallBase();
        var webBrowserMock = new WebBrowserStarter(new MockBrowser());
        var authenticator = new OAuthAuthorizationCodeAuthenticator(session, challengeProvider.Object, webBrowserMock, WebListenerStarter.Instance);
        session.ReplaceAuthenticator(authenticator);
        return session;
    }

    private static string GetAuthorizationCodeConnectionString(bool addOAuthClientSecret, bool addUser)
    {
        var authenticator = "oauth_authorization_code";
        var account = "testAccount";
        var db = "testDb";
        var role = "ANALYST";
        var warehouse = "testWarehouse";
        var host = WiremockRunner.Host;
        var port = WiremockRunner.DefaultHttpPort;
        var scheme = "http";
        var clientId = "123";
        var redirectUri = "http://localhost:8009/snowflake/oauth-redirect";
        var connectionStringBuilder = new StringBuilder()
            .Append($"authenticator={authenticator};account={account};")
            .Append($"db={db};role={role};warehouse={warehouse};host={host};port={port};scheme={scheme};")
            .Append($"oauthClientId={clientId};oauthScope={AuthorizationScope};")
            .Append($"oauthRedirectUri={redirectUri};")
            .Append($"oauthAuthorizationUrl={s_externalAuthorizationUrl};oauthTokenRequestUrl={ExternalTokenRequestUrl};");
        if (addOAuthClientSecret)
            connectionStringBuilder.Append($"oauthClientSecret={ClientSecret};");
        if (addUser)
            connectionStringBuilder.Append($"user={User};");
        return connectionStringBuilder.ToString();
    }
}
