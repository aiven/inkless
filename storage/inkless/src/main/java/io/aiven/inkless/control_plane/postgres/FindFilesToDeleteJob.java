/*
 * Inkless
 * Copyright (C) 2024 - 2025 Aiven OY
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package io.aiven.inkless.control_plane.postgres;

import org.apache.kafka.common.utils.Time;

import org.jooq.DSLContext;
import org.jooq.Record2;
import org.jooq.Select;
import org.jooq.SelectLimitStep;
import org.jooq.generated.enums.FileStateT;
import org.jooq.impl.DSL;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.function.Consumer;

import io.aiven.inkless.control_plane.FileToDelete;

import static org.jooq.generated.Tables.FILES;

public class FindFilesToDeleteJob implements Callable<List<FileToDelete>> {
    private static final Logger LOGGER = LoggerFactory.getLogger(FindFilesToDeleteJob.class);

    private final Time time;
    private final DSLContext jooqCtx;
    private final Instant markedBefore;
    private final int limit;
    private final Consumer<Long> durationCallback;

    public FindFilesToDeleteJob(final Time time,
                                final DSLContext jooqCtx,
                                final Instant markedBefore,
                                final int limit,
                                final Consumer<Long> durationCallback) {
        this.time = time;
        this.jooqCtx = jooqCtx;
        this.markedBefore = markedBefore;
        this.limit = limit;
        this.durationCallback = durationCallback;
    }

    @Override
    public List<FileToDelete> call() {
        return JobUtils.run(this::runOnce, time, durationCallback);
    }

    private List<FileToDelete> runOnce() {
        return buildQuery().fetchStream()
            .map(r -> new FileToDelete(
                r.get(FILES.OBJECT_KEY),
                r.get(FILES.MARKED_FOR_DELETION_AT)
            ))
            .toList();
    }

    // Visible for testing so EXPLAIN checks validate the exact query this job executes.
    Select<Record2<String, Instant>> buildQuery() {
        // No ORDER BY: correctness doesn't need one, because every returned row is eligible and
        // any prefix makes progress. `files_by_marked_for_deletion_deleting_idx` covers the
        // grace-period predicate and lets PostgreSQL stop once it reaches `limit` rows. Walking
        // that index returns the oldest rows first in practice (a plan artifact rather than a
        // contract guarantee), so files that never finish deleting keep getting re-served.
        // Inline the constant state predicate so PostgreSQL parses `'deleting'::file_state_t` as a
        // constant and matches `WHERE state = 'deleting'` on every plan. When jOOQ binds an enum
        // parameter, pgjdbc sends it as `varchar` through `CoerceViaIO` (`STABLE`), which blocks
        // partial-index matching on both custom and generic prepared plans.
        final SelectLimitStep<Record2<String, Instant>> select = jooqCtx.select(
                FILES.OBJECT_KEY,
                FILES.MARKED_FOR_DELETION_AT
            ).from(FILES)
            .where(FILES.STATE.eq(DSL.inline(FileStateT.deleting)))
            .and(FILES.MARKED_FOR_DELETION_AT.lessThan(markedBefore));
        // limit(0) in jOOQ means "no rows", so unbounded must skip the clause entirely.
        return limit > 0 ? select.limit(limit) : select;
    }
}
