import { Body, Controller, Get, Param, Patch, Post, Req, UseGuards } from '@nestjs/common';
import { Roles, RolesGuard } from '@app/common';
import { VehiclesService } from './vehicles.service';
import { CreateVehicleDto } from './dto/create-vehicle.dto';
import { SetInsuranceDto } from './dto/set-insurance.dto';

@Controller('vehicles')
@UseGuards(RolesGuard)
export class VehiclesController {
    constructor(private readonly vehiclesService: VehiclesService) { }

    @Roles('BUSINESS_ADMIN', 'SUPER_ADMIN')
    @Post()
    create(@Body() dto: CreateVehicleDto, @Req() req: any) {
        return this.vehiclesService.create(dto, req.user);
    }

    @Roles('BUSINESS_ADMIN', 'DISPATCHER', 'SUPER_ADMIN')
    @Get()
    list(@Req() req: any) {
        return this.vehiclesService.list(req.user);
    }

    @Roles('BUSINESS_ADMIN', 'SUPER_ADMIN')
    @Patch(':id/assign/:driverId')
    assign(@Param('id') id: string, @Param('driverId') driverId: string, @Req() req: any) {
        return this.vehiclesService.assign(id, driverId, req.user);
    }

    @Roles('BUSINESS_ADMIN', 'SUPER_ADMIN')
    @Patch(':id/maintenance')
    setMaintenance(@Param('id') id: string, @Body('state') state: 'OPERATIONAL' | 'IN_MAINTENANCE', @Req() req: any) {
        return this.vehiclesService.setMaintenance(id, state, req.user);
    }

    @Roles('BUSINESS_ADMIN', 'SUPER_ADMIN')
    @Patch(':id/insurance')
    setInsurance(@Param('id') id: string, @Body() dto: SetInsuranceDto, @Req() req: any) {
        return this.vehiclesService.setInsurance(id, dto.insuranceExpiry, req.user);
    }
}