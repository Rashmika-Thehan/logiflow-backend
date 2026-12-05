import { Body, Controller, Get, Ip, Post, Req, Res, UseGuards } from '@nestjs/common';
import type { Request, Response } from 'express';
import { JwtAuthGuard } from '@app/common';
import { AuthService } from './auth.service';
import { RegisterDto } from './dto/register.dto';
import { LoginDto } from './dto/login.dto';
import { GoogleAuthGuard } from './guards/google-auth.guard';
import { Public } from '@app/common';
import { Throttle } from '@nestjs/throttler';

// Secure by default in production; COOKIE_SECURE overrides either way. A Secure cookie is also sent
// cross-site (SameSite=None), which the frontend on its own domain needs. CSRF is covered by the
// gateway's Origin check.
const COOKIE_SECURE = (process.env.COOKIE_SECURE ?? String(process.env.NODE_ENV === 'production')) === 'true';
const COOKIE_OPTIONS = {
    httpOnly: true,
    secure: COOKIE_SECURE,
    sameSite: (COOKIE_SECURE ? 'none' : 'lax') as 'none' | 'lax',
};

@Controller('auth')
export class AuthController {
    constructor(private readonly authService: AuthService) { }

    private setAuthCookies(res: Response, tokens: { accessToken: string; refreshToken: string }) {
        res.cookie('accessToken', tokens.accessToken, {
            ...COOKIE_OPTIONS,
            maxAge: 15 * 60 * 1000, // 15 mins
        });
        res.cookie('refreshToken', tokens.refreshToken, {
            ...COOKIE_OPTIONS,
            maxAge: 5 * 24 * 60 * 60 * 1000, // 5 days
        });
    }

    @Public()
    @Throttle({ default: { limit: 10, ttl: 60_000 } })
    @Post('register')
    async register(@Body() dto: RegisterDto, @Res({ passthrough: true }) res: Response) {
        const tokens = await this.authService.register(dto);
        this.setAuthCookies(res, tokens);
        return { message: 'Registration successful', ...tokens };
    }

    @Public()
    @Throttle({ default: { limit: 10, ttl: 60_000 } })
    @Post('login')
    async login(
        @Body() dto: LoginDto,
        @Ip() ip: string,
        @Res({ passthrough: true }) res: Response,
    ) {
        const tokens = await this.authService.login(dto, ip);
        this.setAuthCookies(res, tokens);
        return { message: 'Login successful', ...tokens };
    }

    @Public()
    @Throttle({ default: { limit: 30, ttl: 60_000 } })
    @Post('refresh')
    async refresh(
        @Req() req: Request,
        @Body('refreshToken') bodyRefreshToken: string | undefined,
        @Res({ passthrough: true }) res: Response,
    ) {
        const refreshToken = req.cookies?.refreshToken || bodyRefreshToken;
        const tokens = await this.authService.refresh(refreshToken);
        this.setAuthCookies(res, tokens);
        return { message: 'Token refreshed successfully', ...tokens };
    }

    @UseGuards(JwtAuthGuard)
    @Post('logout')
    async logout(@Req() req: any, @Body('refreshToken') bodyRefreshToken: string | undefined, @Res({ passthrough: true }) res: Response) {
        await this.authService.logout(req.user, req.cookies?.refreshToken || bodyRefreshToken);
        // Same attributes as when set: a browser ignores a clear for a SameSite=None cookie without them.
        res.clearCookie('accessToken', COOKIE_OPTIONS);
        res.clearCookie('refreshToken', COOKIE_OPTIONS);
        return { success: true };
    }

    @Public()
    @UseGuards(GoogleAuthGuard)
    @Get('google')
    googleAuth() {
    }

    @Public()
    @UseGuards(GoogleAuthGuard)
    @Get('google/callback')
    async googleCallback(@Req() req: any, @Res() res: Response) {
        const result = await this.authService.validateOAuthLogin(req.user);
        this.setAuthCookies(res, result);
        const frontendUrl = (process.env.FRONTEND_URL ?? 'http://localhost:5173').replace(/\/+$/, '');
        const redirectUrl = new URL(`${frontendUrl}/auth/callback`);
        redirectUrl.searchParams.set('accessToken', result.accessToken);
        redirectUrl.searchParams.set('refreshToken', result.refreshToken);
        res.redirect(redirectUrl.toString());
    }

    @Get('me')
    me(@Req() req: any) {
        return { userId: req.user.userId, tenantId: req.user.tenantId, role: req.user.role };
    }
}
