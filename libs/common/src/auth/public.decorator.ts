import { SetMetadata } from '@nestjs/common';

export const IS_PUBLIC_KEY = 'isPublic';
export const Public = () => SetMetadata(IS_PUBLIC_KEY, true);

// Lets one route read the access token from `?token=` as well. Only for clients that cannot send an
// Authorization header, i.e. a browser EventSource (SSE). Never put it on ordinary routes: URLs
// end up in browser history and proxy/ingress access logs.
export const ALLOW_QUERY_TOKEN_KEY = 'allowQueryToken';
export const AllowQueryToken = () => SetMetadata(ALLOW_QUERY_TOKEN_KEY, true);
