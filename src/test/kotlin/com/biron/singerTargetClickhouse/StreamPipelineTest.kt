package com.biron.singerTargetClickhouse

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.ShouldSpec
import io.kotest.matchers.collections.shouldHaveSize
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import io.mockk.every
import io.mockk.mockk
import java.io.StringWriter

class StreamPipelineTest : ShouldSpec({

	afterTest { checkAndClearAllMocks() }

	fun schema(stream: String, cleanFirst: Boolean = false): String =
		"""{
			"type":"SCHEMA",
			"stream":"$stream",
			"schema":{"type":["null","object"],"properties":{"id":{"type":"integer"}}},
			"key_properties":["id"],
			"clean_first":${if (cleanFirst) "true" else "false"}
		}""".trimIndent()

	fun record(stream: String, id: Int): String =
		"""{"type":"RECORD","stream":"$stream","record":{"id":$id}}"""

	fun state(bookmark: String): String =
		"""{"type":"STATE","value":{"bookmark":"$bookmark"}}"""

	fun connectionFor(expectedConfig: TargetConfig, conn: TargetConnection): (TargetConfig) -> TargetConnection =
		{ actualConfig ->
			actualConfig shouldBe expectedConfig
			conn
		}

	context("StreamPipeline (real StreamProcessor)") {
		val baseConfig = TargetConfig(
			host = "h", port = 1, username = "u", password = "p", database = "db",
			finalizeConcurrency = 1,
		)

		should("writes STATE messages verbatim and triggers a commit") {
			val conn: TargetConnection = mockk {
				every { listTables() } returns emptyList()
				every { getDatabase() } returns "db"
			}
			conn.captureRunQueries()
			val rowWriters = conn.captureRowWriters()

			val out = StringWriter()
			val input = buildString {
				append(schema("users")); append("\n")
				append(record("users", 1)); append("\n")
				append(state("x")); append("\n")
			}.byteInputStream()

			StreamPipeline.forConfig(baseConfig, connectionFor(baseConfig, conn)).run(input, out)

			out.toString().trim() shouldBe """{"bookmark":"x"}"""
			rowWriters.streams.size shouldBe 1
			rowWriters.streams.first().closed shouldBe true
		}

		should("renames non-active tables on ACTIVE_STREAMS") {
			val conn: TargetConnection = mockk {
				every { listTables() } returns listOf("tickets", "tickets__tags", "obsolete")
				every { renameObsoleteTable("obsolete") } returns QueryResult(emptyList(), 0)
			}

			val out = StringWriter()
			val input = """{"type":"ACTIVE_STREAMS","streams":["tickets"]}""".byteInputStream()

			StreamPipeline.forConfig(baseConfig, connectionFor(baseConfig, conn)).run(input, out)
			// Strict mockk: any rename of "tickets" or "tickets__tags" would fail (no stub).
		}

		should("fails the run and renames no table on an ACTIVE_STREAMS message without a streams array of strings") {
			val conn: TargetConnection = mockk {
				every { listTables() } returns listOf("tickets", "obsolete")
			}

			val out = StringWriter()
			val input = """{"type":"ACTIVE_STREAMS","streams":null}""".byteInputStream()

			shouldThrow<IllegalStateException> {
				StreamPipeline.forConfig(baseConfig, connectionFor(baseConfig, conn)).run(input, out)
			}.message shouldContain "requires a [streams] array of strings"
			// Strict mockk: renaming a table would fail on the missing renameObsoleteTable stub.
		}

		should("renames no table on ACTIVE_STREAMS when ignore_active_streams is set") {
			val conn: TargetConnection = mockk {
				every { listTables() } returns listOf("tickets", "obsolete")
			}
			// Strict mockk: renameObsoleteTable is unstubbed, so any rename fails the test.

			val out = StringWriter()
			val input = """
				{"type":"ACTIVE_STREAMS","streams":["tickets"]}
				{"type":"ACTIVE_STREAMS","streams":["obsolete"]}
			""".trimIndent().byteInputStream()

			val cfg = baseConfig.copy(ignoreActiveStreams = true)
			StreamPipeline.forConfig(cfg, connectionFor(cfg, conn)).run(input, out)
		}

		should("keeps subtables of active streams and exact-name extra-active tables, ignores already-prefixed ones") {
			val tables = listOf(
				"tickets",          // active stream — keep
				"tickets__tags",    // subtable of active stream — keep
				"audits",           // extra_active_tables — keep
				"audits__events",   // subtable of extra-active — keep
				"_dropped_legacy",  // already dropped — keep
				"_archived_legacy", // archived — keep
				"legacy_metrics",   // unrelated — rename
			)
			val conn: TargetConnection = mockk {
				every { listTables() } returns tables
				every { renameObsoleteTable("audits__events") } returns QueryResult(emptyList(), 0)
				every { renameObsoleteTable("legacy_metrics") } returns QueryResult(emptyList(), 0)
			}

			val out = StringWriter()
			val input = """{"type":"ACTIVE_STREAMS","streams":["tickets", "nonExistingTable"]}""".byteInputStream()

			val cfg = baseConfig.copy(extraActiveTables = setOf("audits"))
			StreamPipeline.forConfig(cfg, connectionFor(cfg, conn)).run(input, out)
			// Strict mockk: any other rename would fail (no stub).
		}

		should("keeps an extra-active table whose name starts with the subtable separator") {
			val conn: TargetConnection = mockk {
				every { listTables() } returns listOf("product", "_singer_state")
			}

			val out = StringWriter()
			val input = """{"type":"ACTIVE_STREAMS","streams":["product"]}""".byteInputStream()

			val cfg = baseConfig.copy(
				subtableSeparator = "_",
				extraActiveTables = setOf("_singer_state"),
			)
			StreamPipeline.forConfig(cfg, connectionFor(cfg, conn)).run(input, out)
			// Strict mockk: any rename would fail (no stub).
		}

		should("respects a custom subtable separator when matching active streams") {
			val conn: TargetConnection = mockk {
				every { listTables() } returns listOf("orders", "orders::items", "orders__items")
				every { renameObsoleteTable("orders__items") } returns QueryResult(emptyList(), 0)
			}

			val out = StringWriter()
			val input = """{"type":"ACTIVE_STREAMS","streams":["orders"]}""".byteInputStream()

			val cfg = baseConfig.copy(subtableSeparator = "::")
			StreamPipeline.forConfig(cfg, connectionFor(cfg, conn)).run(input, out)
		}

		should("keeps an active stream whose name contains the subtable separator (flat schema)") {
			val conn: TargetConnection = mockk {
				every { listTables() } returns listOf("foo__bar", "baz", "obsolete")
				every { renameObsoleteTable("obsolete") } returns QueryResult(emptyList(), 0)
			}

			val out = StringWriter()
			val input = """{"type":"ACTIVE_STREAMS","streams":["foo__bar", "baz"]}""".byteInputStream()

			StreamPipeline.forConfig(baseConfig, connectionFor(baseConfig, conn)).run(input, out)
			// Strict mockk: any rename of "foo__bar" would fail (no stub).
		}

		should("keeps the shortened root and child tables of an active stream with a long name") {
			val longStream = "opportunity_line_item_schedules_" + "x".repeat(40)
			val conn: TargetConnection = mockk {
				every { listTables() } returns listOf(
					escapeIdentifier(longStream).removeSurrounding("`"),
					escapeIdentifier("${longStream}__tags").removeSurrounding("`"),
					"obsolete",
				)
				every { renameObsoleteTable("obsolete") } returns QueryResult(emptyList(), 0)
			}

			val out = StringWriter()
			val input = """{"type":"ACTIVE_STREAMS","streams":["$longStream"]}""".byteInputStream()

			StreamPipeline.forConfig(baseConfig, connectionFor(baseConfig, conn)).run(input, out)
			// Strict mockk: any rename of the long stream's tables would fail (no stub).
		}
	}

	context("StreamPipeline dispatch (with injected fake factory)") {
		val baseConfig = TargetConfig(
			host = "h", port = 1, username = "u", password = "p", database = "db",
			finalizeConcurrency = 1,
		)

		val schemaUsers = schema("users")
		val schemaOrders = schema("orders")

		fun runWith(
			factory: RecordingStreamProcessorFactory,
			vararg lines: String,
			streamsToReplace: List<String> = emptyList(),
			setup: TargetConnection.() -> Unit = { captureRunQueries() },
		): Pair<TargetConnection, StringWriter> {
			val conn: TargetConnection = mockk {
				every { listTables() } returns emptyList()
			}
			conn.setup()
			val out = StringWriter()
			val input = (lines.joinToString("\n") + "\n").byteInputStream()
			StreamPipeline.forConfig(baseConfig, connectionFor(baseConfig, conn), streamProcessorFactory = factory.asFactory())
				.run(input, out, streamsToReplace)
			return conn to out
		}

		should("invokes the factory once per SCHEMA, with the stream name and cleanFirst flag") {
			val factory = RecordingStreamProcessorFactory()
			runWith(factory, schemaUsers, schemaOrders)

			factory.invocations.map { it.stream } shouldBe listOf("users", "orders")
			factory.invocations.all { !it.cleanFirst } shouldBe true
		}

		/**
		 * A connection whose database holds [tables], which ACTIVE_STREAMS may rename to `_dropped_`, and with [restorable] back.
		 * Strict mockk: renaming a table back fails the test unless [restorable].
		 */
		fun TargetConnection.holding(tables: MutableList<String>, restorable: Boolean = false) {
			every { listTables() } answers { tables.toList() }
			every { renameObsoleteTable(any()) } answers {
				tables[tables.indexOf(firstArg())] = "_dropped_${firstArg<String>()}"
				QueryResult(emptyList(), 0)
			}
			if (restorable) every { restoreDroppedTable(any()) } answers {
				tables[tables.indexOf("_dropped_${firstArg<String>()}")] = firstArg()
				QueryResult(emptyList(), 0)
			}
			captureRunQueries()
		}

		should("gives a SCHEMA the tables left after ACTIVE_STREAMS renamed some as dropped") {
			val factory = RecordingStreamProcessorFactory()
			val tables = mutableListOf("users", "orders")
			runWith(factory, """{"type":"ACTIVE_STREAMS","streams":["users"]}""", schemaUsers) { holding(tables) }

			factory.invocations.single().existingTables shouldBe listOf("users", "_dropped_orders")
		}

		should("renames back the tables of a stream whose SCHEMA comes after ACTIVE_STREAMS renamed them as dropped") {
			val factory = RecordingStreamProcessorFactory()
			val tables = mutableListOf("users", "orders")
			runWith(factory, """{"type":"ACTIVE_STREAMS","streams":["users"]}""", schemaOrders) { holding(tables, restorable = true) }

			factory.invocations.single().existingTables shouldBe listOf("users", "orders")
			tables shouldBe listOf("users", "orders")
		}

		should("keeps the tables of a stream that received a SCHEMA in the run, even when ACTIVE_STREAMS does not list it") {
			val factory = RecordingStreamProcessorFactory()
			val tables = mutableListOf("users", "orders", "obsolete")
			runWith(factory, schemaOrders, """{"type":"ACTIVE_STREAMS","streams":["users"]}""") { holding(tables) }

			tables shouldBe listOf("users", "orders", "_dropped_obsolete")
		}

		should("dispatches RECORD messages to the per-stream processor") {
			val factory = RecordingStreamProcessorFactory()
			runWith(
				factory,
				schemaUsers, record("users", 1), record("users", 2),
				schemaOrders, record("orders", 99),
			)

			val users = factory.produced.first { it.stream == "users" }
			val orders = factory.produced.first { it.stream == "orders" }
			users.recordedRecords shouldHaveSize 2
			orders.recordedRecords shouldHaveSize 1
		}

		should("commits the previous processor when a second SCHEMA arrives for the same stream") {
			val factory = RecordingStreamProcessorFactory()
			runWith(
				factory,
				schemaUsers, record("users", 1),
				schemaUsers, // re-emitting SCHEMA must commit the in-flight processor
				record("users", 2),
			)

			factory.produced shouldHaveSize 2
			factory.produced[0].commitCount shouldBe 1
		}

		should("commits every registered processor when STATE is received") {
			val factory = RecordingStreamProcessorFactory()
			val (_, out) = runWith(
				factory,
				schemaUsers, record("users", 1),
				schemaOrders, record("orders", 99),
				state("checkpoint-1"),
			)

			factory.produced.forEach { it.commitCount shouldBe 1 }
			out.toString().trim() shouldBe """{"bookmark":"checkpoint-1"}"""
		}

		should("finalizes every registered processor at end-of-stream") {
			val factory = RecordingStreamProcessorFactory()
			runWith(factory, schemaUsers, schemaOrders)

			factory.produced.forEach { it.finalizeCount shouldBe 1 }
		}

		should("reclaims the deleted rows of the run's tables once every stream is finalized") {
			val factory = RecordingStreamProcessorFactory()
			var finalizedFirst = false
			lateinit var queries: RunQueryCapture
			runWith(factory, schemaUsers, schemaOrders, setup = {
				queries = captureRunQueries { q ->
					if (q.contains("system.parts")) finalizedFirst = factory.produced.all { it.finalizeCount == 1 }
					QueryResult(emptyList(), rows = 0)
				}
			})

			queries.queries.single() shouldContain "AND table IN ('users', 'orders')"
			finalizedFirst shouldBe true
		}

		should("does not finalize when a record-handler exception aborts the run") {
			val factory = RecordingStreamProcessorFactory().apply {
				onProduced = { it.processRecordError = IllegalStateException("simulated failure") }
			}
			val conn: TargetConnection = mockk {
				every { listTables() } returns emptyList()
			}
			val out = StringWriter()
			val input = (schemaUsers + "\n" + record("users", 1) + "\n").byteInputStream()

			shouldThrow<IllegalStateException> {
				StreamPipeline.forConfig(baseConfig, connectionFor(baseConfig, conn), streamProcessorFactory = factory.asFactory()).run(input, out)
			}.message shouldContain "simulated failure"

			factory.produced.first().finalizeCount shouldBe 0
		}

		should("emit neither the state nor its bookmarks when an insert closed in the background failed") {
			val factory = RecordingStreamProcessorFactory().apply {
				onProduced = { it.backgroundInsertError = IllegalStateException("simulated auto-end failure") }
			}
			val config = baseConfig.copy(stateCommentKey = "_singer_state")
			val conn: TargetConnection = mockk {
				every { listTables() } returns listOf("users")
				every { getDatabase() } returns "db"
			}
			val queries = conn.captureRunQueries { q ->
				if (q.startsWith("SELECT name, comment FROM system.tables")) QueryResult(listOf(listOf("users", "")), 1)
				else QueryResult(emptyList(), 0)
			}
			val out = StringWriter()
			val input = listOf(schemaUsers, record("users", 1), """{"type":"STATE","value":{"bookmarks":{"users":1}}}""")
				.joinToString("\n", postfix = "\n").byteInputStream()

			shouldThrow<IllegalStateException> {
				StreamPipeline.forConfig(config, connectionFor(config, conn), streamProcessorFactory = factory.asFactory()).run(input, out)
			}.message shouldContain "simulated auto-end failure"

			out.toString() shouldBe ""
			queries.queries.filter { it.startsWith("ALTER") } shouldBe emptyList()
		}

		context("writes the bookmarks of the streams that received a SCHEMA or are listed in ACTIVE_STREAMS only") {
			listOf(false, true).forEach { ignoreActiveStreams ->
				should("with ignore_active_streams = $ignoreActiveStreams") {
					val factory = RecordingStreamProcessorFactory()
					val config = baseConfig.copy(
						stateCommentKey = "_singer_state",
						ignoreActiveStreams = ignoreActiveStreams,
						extraActiveTables = setOf("users", "products"),
					)
					val tables = listOf("users", "orders", "products")
					val conn: TargetConnection = mockk {
						every { listTables() } returns tables
						every { getDatabase() } returns "db"
					}
					val queries = conn.captureRunQueries { q ->
						if (q.startsWith("SELECT name, comment FROM system.tables")) QueryResult(tables.map { listOf(it, "") }, tables.size)
						else QueryResult(emptyList(), 0)
					}
					val out = StringWriter()
					val input = listOf(
						"""{"type":"STATE","value":{"bookmarks":{"users":1,"orders":2,"products":3}}}""",
						"""{"type":"ACTIVE_STREAMS","streams":["orders"]}""",
						schemaUsers,
						"""{"type":"STATE","value":{"bookmarks":{"users":1,"orders":2,"products":3}}}""",
					).joinToString("\n", postfix = "\n").byteInputStream()

					StreamPipeline.forConfig(config, connectionFor(config, conn), streamProcessorFactory = factory.asFactory()).run(input, out)

					out.toString().lines().filter { it.isNotEmpty() } shouldBe List(2) { """{"bookmarks":{}}""" }
					queries.queries.filter { it.startsWith("ALTER") } shouldBe listOf(
						"""ALTER TABLE `orders` MODIFY COMMENT '{"_singer_state":{"stream":"orders","table":"orders","bookmark":2}}'""",
						"""ALTER TABLE `users` MODIFY COMMENT '{"_singer_state":{"stream":"users","table":"users","bookmark":1}}'""",
					)
				}
			}
		}

		context("stream names containing the subtable separator") {
			// The property `roles` of `users` makes the child table `users__roles`.
			val schemaUsersWithRoles = """{"type":"SCHEMA","stream":"users","schema":{"type":["null","object"],""" +
				""""properties":{"id":{"type":"integer"},"roles":{"type":"array","items":{"type":"string"}}}},"key_properties":["id"]}"""
			val schemaUsersRoles = schema("users__roles")

			should("accepts a stream whose tables are not tables of another stream of the run") {
				val factory = RecordingStreamProcessorFactory()
				runWith(factory, schemaUsers, schemaUsersRoles, schemaUsers)

				factory.invocations.map { it.stream } shouldBe listOf("users", "users__roles", "users")
			}

			listOf(
				Triple(schemaUsersWithRoles, schemaUsersRoles, "[users__roles]: its table `users__roles` is already a table of stream [users]"),
				Triple(schemaUsersRoles, schemaUsersWithRoles, "[users]: its table `users__roles` is already a table of stream [users__roles]"),
			).forEach { (first, second, message) ->
				should("fails the run before touching the tables of a SCHEMA, on: $message") {
					val factory = RecordingStreamProcessorFactory()
					val conn: TargetConnection = mockk {
						every { listTables() } returns emptyList()
					}
					val out = StringWriter()
					val input = "$first\n$second\n".byteInputStream()

					shouldThrow<IllegalStateException> {
						StreamPipeline.forConfig(baseConfig, connectionFor(baseConfig, conn), streamProcessorFactory = factory.asFactory()).run(input, out)
					}.message shouldContain message
					factory.invocations shouldHaveSize 1
				}
			}
		}

		should("propagates cleanFirst from the SCHEMA message to the factory") {
			val factory = RecordingStreamProcessorFactory()
			runWith(factory, schema("users", cleanFirst = true))

			factory.invocations.single().cleanFirst shouldBe true
		}

		should("drops tables for streams listed in streamsToReplace before creating the new processor") {
			val factory = RecordingStreamProcessorFactory()
			lateinit var queries: RunQueryCapture
			runWith(
				factory,
				schemaUsers,
				streamsToReplace = listOf("users"),
				setup = { queries = captureRunQueries() },
			)

			queries.queries.any { it.startsWith("DROP TABLE IF EXISTS `users`") } shouldBe true
			factory.invocations.single().stream shouldBe "users"
		}

		should("throws when a RECORD arrives before its SCHEMA") {
			val factory = RecordingStreamProcessorFactory()
			val conn: TargetConnection = mockk {
				every { listTables() } returns emptyList()
			}
			val out = StringWriter()
			val input = (record("users", 1) + "\n").byteInputStream()

			shouldThrow<IllegalStateException> {
				StreamPipeline.forConfig(baseConfig, connectionFor(baseConfig, conn), streamProcessorFactory = factory.asFactory()).run(input, out)
			}.message shouldContain "before Schema is defined"
		}
	}
})
