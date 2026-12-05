import { ShipmentsService } from './shipments.service';
import { CreateShipmentDto } from './dto/create-shipment.dto';
import { Body, Controller, Get, Param, Post, Query, UseGuards } from '@nestjs/common';
import { Auth, Public, Roles, RolesGuard } from '@app/common';
import { SCOPES } from '@app/contracts';
import { ListShipmentsQueryDto } from './dto/list-shipments.dto';
import { VerifyDeliveryDto } from './dto/verify-delivery.dto';
import { Req } from '@nestjs/common';

@Controller('shipments')
export class ShipmentsController {
    constructor(private readonly shipmentsService: ShipmentsService) { }

    @Auth({ roles: ['BUSINESS_ADMIN'], scopes: [SCOPES.SHIPMENTS_WRITE] })
    @Post()
    create(@Body() dto: CreateShipmentDto, @Req() req: any) {
        return this.shipmentsService.create(dto, {
            cookie: req.headers.cookie,
            authorization: req.headers.authorization,
        });
    }

    @UseGuards(RolesGuard)
    @Roles('BUSINESS_ADMIN', 'DISPATCHER')
    @Get()
    list(@Query() query: ListShipmentsQueryDto) {
        return this.shipmentsService.list(query);
    }

    @Public()
    @Get('track/:trackingCode')
    trackPublic(@Param('trackingCode') trackingCode: string) {
        return this.shipmentsService.trackPublic(trackingCode);
    }

    @Auth({ roles: ['BUSINESS_ADMIN', 'DISPATCHER'], scopes: [SCOPES.SHIPMENTS_READ] })
    @Get(':id')
    get(@Param('id') id: string) {
        return this.shipmentsService.get(id);
    }

    @UseGuards(RolesGuard)
    @Roles('DRIVER')
    @Get(':id/driver-view')
    driverView(@Param('id') id: string, @Req() req: any) {
        return this.shipmentsService.driverView(id, req.user.userId);
    }

    // explicitly both roles
    @UseGuards(RolesGuard)
    @Roles('BUSINESS_ADMIN', 'DISPATCHER')
    @Post(':id/cancel')
    cancel(@Param('id') id: string) {
        return this.shipmentsService.cancel(id);
    }

    @UseGuards(RolesGuard)
    @Roles('BUSINESS_ADMIN', 'DISPATCHER')
    @Post(':id/retry')
    retry(@Param('id') id: string) {
        return this.shipmentsService.retry(id);
    }

    @UseGuards(RolesGuard)
    @Roles('DRIVER')
    @Post(':id/verify-delivery')
    verifyDelivery(@Param('id') id: string, @Body() dto: VerifyDeliveryDto, @Req() req: any) {
        return this.shipmentsService.verifyDelivery(id, dto.otp, req.user.userId);
    }

    @UseGuards(RolesGuard)
    @Roles('BUSINESS_ADMIN', 'DISPATCHER')
    @Post(':id/reissue-otp')
    reissueOtp(@Param('id') id: string) {
        return this.shipmentsService.reissueOtp(id);
    }
}
