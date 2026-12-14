export type ObservedHour = {
  routeId: string;
  serviceDate: string;
  hourStart: string;
  matched: number;
  early: number;
  onTime: number;
  late: number;
  median: number;
  p90: number;
  earlyTolerance: number;
  lateTolerance: number;
};

export type RoutePerformance = {
  exportedAt: string;
  hours: ObservedHour[];
};
