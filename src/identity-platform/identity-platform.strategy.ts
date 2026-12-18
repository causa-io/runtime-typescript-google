import type { User } from '@causa/runtime';
import {
  Logger,
  throwHttpErrorResponse,
  UnauthenticatedErrorDto,
} from '@causa/runtime/nestjs';
import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { PassportStrategy } from '@nestjs/passport';
import type { Request } from 'express';
import { Auth, type DecodedIdToken } from 'firebase-admin/auth';
import { Strategy } from 'passport-http-bearer';

/**
 * A Passport strategy that verifies a bearer token using Google Identity Platform.
 *
 * By default, the token is read from the `Authorization` header, the `access_token` body property, or the
 * `access_token` query parameter.
 *
 * The following configuration keys are supported:
 * - `IDENTITY_PLATFORM_STRATEGY_CHECK_REVOKED_TOKEN`: Set to `true` to also check whether the token was revoked. This
 *   implies a call to the Identity Platform, which will increase latency.
 * - `IDENTITY_PLATFORM_STRATEGY_ALLOW_BODY_TOKEN`: Set to `false` to ignore the `access_token` body property.
 * - `IDENTITY_PLATFORM_STRATEGY_ALLOW_QUERY_TOKEN`: Set to `false` to ignore the `access_token` query parameter.
 */
@Injectable()
export class IdentityPlatformStrategy extends PassportStrategy(Strategy) {
  /**
   * Whether to check for revoked tokens when validating them.
   */
  private readonly checkRevoked: boolean;

  /**
   * Whether the token can be read from the `access_token` body property.
   */
  private readonly allowBodyToken: boolean;

  /**
   * Whether the token can be read from the `access_token` query parameter.
   */
  private readonly allowQueryToken: boolean;

  constructor(
    private readonly auth: Auth,
    private readonly configService: ConfigService,
    private readonly logger: Logger,
  ) {
    super();

    this.logger.setContext(IdentityPlatformStrategy.name);
    this.checkRevoked =
      String(
        this.configService.get(
          'IDENTITY_PLATFORM_STRATEGY_CHECK_REVOKED_TOKEN',
        ),
      ) === 'true';
    this.allowBodyToken =
      String(
        this.configService.get('IDENTITY_PLATFORM_STRATEGY_ALLOW_BODY_TOKEN'),
      ) !== 'false';
    this.allowQueryToken =
      String(
        this.configService.get('IDENTITY_PLATFORM_STRATEGY_ALLOW_QUERY_TOKEN'),
      ) !== 'false';
  }

  /**
   * Extracts the token from the request and validates it.
   * The body and query parameters are hidden from the underlying bearer strategy if reading the token from them is
   * disallowed.
   *
   * @param req The request to authenticate.
   * @param options Options passed by Passport.
   */
  override authenticate(req: Request, options?: object): void {
    if (this.allowBodyToken && this.allowQueryToken) {
      return super.authenticate(req, options);
    }

    const tokenRequest: Request = Object.create(req, {
      ...(this.allowBodyToken ? {} : { body: { value: undefined } }),
      ...(this.allowQueryToken ? {} : { query: { value: undefined } }),
    });
    super.authenticate(tokenRequest, options);
  }

  async validate(token: string): Promise<User> {
    let decodedToken!: DecodedIdToken;
    try {
      decodedToken = await this.auth.verifyIdToken(token, this.checkRevoked);
    } catch (error: any) {
      if (error.code === 'auth/id-token-expired') {
        this.logger.info('Received expired token.');
      } else {
        this.logger.warn({ error: error.stack }, 'Token verification failed.');
      }

      throwHttpErrorResponse(new UnauthenticatedErrorDto());
    }

    const user = {
      ...decodedToken,
      id: decodedToken.uid,
    } as User;
    delete user.uid;

    return user;
  }
}
