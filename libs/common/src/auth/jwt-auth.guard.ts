import { ExecutionContext, Injectable } from '@nestjs/common';
import { Reflector } from '@nestjs/core';
import { AuthGuard } from '@nestjs/passport';
import { ALLOW_QUERY_TOKEN_KEY, IS_PUBLIC_KEY } from './public.decorator';

@Injectable()
export class JwtAuthGuard extends AuthGuard('jwt') {
    constructor(private readonly reflector: Reflector) {
        super();
    }

    canActivate(context: ExecutionContext) {
        // WebSocket handlers authenticate once at connect time (see tracking-service's WsAuthService).
        if (context.getType() !== 'http') return true;
        const isPublic = this.reflector.getAllAndOverride<boolean>(IS_PUBLIC_KEY, [
            context.getHandler(),
            context.getClass(),
        ]);
        if (isPublic) return true;

        // The JWT strategy reads only the cookie and the Authorization header. A route marked
        // @AllowQueryToken() may also pass the token as ?token=, which is moved into the header here.
        const allowQueryToken = this.reflector.getAllAndOverride<boolean>(ALLOW_QUERY_TOKEN_KEY, [
            context.getHandler(),
            context.getClass(),
        ]);
        if (allowQueryToken) {
            const req = context.switchToHttp().getRequest();
            const token = req.query?.token;
            if (typeof token === 'string' && token && !req.headers.authorization) {
                req.headers.authorization = `Bearer ${token}`;
            }
        }
        return super.canActivate(context);
    }
}