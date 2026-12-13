package operator;

import com.uber.h3core.H3Core;
import model.AisEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;
import util.GeoMath;

import java.util.List;

public class H3SpatialExpandFlatMap extends RichFlatMapFunction<AisEvent, H3SpatialExpandFlatMap.H3CellEvent> {
    public static class H3CellEvent {
        public long h3CellId;
        public AisEvent vessel;

        public H3CellEvent() {}
        public H3CellEvent(long h3CellId, AisEvent vessel) {
            this.h3CellId = h3CellId;
            this.vessel = vessel;
        }
    }

    private static final int H3_RESOLUTION = 8; // Cạnh ~460m, bao phủ trọn vẹn ngưỡng 300m
    private transient H3Core h3;

    @Override
    public void open(OpenContext openContext) throws Exception {
        this.h3 = H3Core.newInstance();
    }

    @Override
    public void flatMap(AisEvent event, Collector<H3CellEvent> out) {
        if (event.isStatic || event.sog == null || event.sog >= 5.0) return;
        if (!GeoMath.isOutsideTerritorialSea(event.lat, event.lon)) return;

        long centerCell = h3.latLngToCell(event.lat, event.lon, H3_RESOLUTION);
        List<Long> k1Ring = h3.gridDisk(centerCell, 1); // 1 ô tâm + 6 ô láng giềng = 7 ô

        for (Long cellId : k1Ring) {
            out.collect(new H3CellEvent(cellId, event));
        }
    }
}