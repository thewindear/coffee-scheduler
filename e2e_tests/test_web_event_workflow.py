"""Browser acceptance: install the browser-test extra and run playwright install chromium."""

import json

import pytest

from app.core.access import Grant
from e2e_tests.conftest import seed_service
from e2e_tests.helpers import (
    WEB_DIST_DIR,
    ack_task,
    create_subscription,
    pull_tasks,
    upsert_event_type,
)


async def test_manage_emit_inspect_multihop_and_rerun_in_browser(bundle_factory):
    playwright = pytest.importorskip("playwright.async_api")
    expect = playwright.expect
    async with bundle_factory(web_dist_dir=WEB_DIST_DIR) as (app, client, _, _):
        _, worker = await seed_service(
            app, "formatter", business="news", grants=[Grant("event_emit", "news", "", "formatted")]
        )
        await seed_service(app, "indexer", business="news")
        await upsert_event_type(client, "news", "formatted")
        await create_subscription(
            client,
            business_id="news",
            event_type="formatted",
            recipient_service="indexer",
            step="index",
            queue="index-jobs",
        )

        async with playwright.async_playwright() as driver:
            browser = await driver.chromium.launch()
            page = await browser.new_page()

            # Serve the built SPA and forward its actual requests to this isolated ASGI app.
            async def serve(route):
                req = route.request
                headers = dict(req.headers)
                headers["authorization"] = headers.get("authorization", "")
                response = await client.request(
                    req.method, req.url, content=req.post_data_buffer, headers=headers
                )
                await route.fulfill(
                    status=response.status_code,
                    body=response.content,
                    content_type=response.headers.get("content-type"),
                )

            await page.route("http://test/**", serve)
            token = client.headers["authorization"].removeprefix("Bearer ")
            await page.add_init_script(
                f"localStorage.setItem('cs_admin_token', {json.dumps(token)});"
                """localStorage.setItem('cs_admin_ui', JSON.stringify({state:{locale:'en-US'},version:0}));"""
            )
            await page.goto("http://test/admin/event-types")
            await page.get_by_role("button", name="Create Event Type").click()
            dialog = page.get_by_role("dialog")
            await dialog.get_by_label("Business ID", exact=True).fill("news")
            await dialog.get_by_label("Event Type", exact=True).fill("received")
            await dialog.get_by_role("button", name="Save").click()
            await expect(page.get_by_role("cell", name="received", exact=True)).to_be_visible()

            await page.get_by_role("link", name="Subscriptions", exact=True).click()
            await page.get_by_role("button", name="Create Subscription").click()
            await dialog.get_by_label("Business ID", exact=True).fill("news")
            await dialog.get_by_label("Event Type", exact=True).select_option("received")
            await dialog.get_by_label("Recipient Service").fill("formatter")
            await dialog.get_by_label("Step", exact=True).fill("format")
            await dialog.get_by_label("Delivery Queue").fill("format-jobs")
            await dialog.get_by_role("button", name="Confirm").click()
            await expect(page.get_by_role("cell", name="format-jobs", exact=True)).to_be_visible()

            await page.get_by_role("link", name="Events", exact=True).click()
            await page.get_by_role("button", name="Emit test event").click()
            await dialog.get_by_label("Business ID").fill("news")
            await dialog.get_by_label("Event Type", exact=True).fill("received")
            async with page.expect_response(
                lambda r: r.url.endswith("/api/v1/events") and r.request.method == "POST"
            ) as emitted:
                await dialog.get_by_role("button", name="Emit test event").click()
            root = await (await emitted.value).json()
            await expect(dialog.get_by_role("heading", name="Event details")).to_be_visible()

            # Workers drive two real dispatches on the trace created in the browser.
            assert await app.state.delivery_dispatcher.dispatch_once() == 1
            (task,) = await pull_tasks(client, queue="format-jobs", worker_id="w", headers=worker)
            child = await ack_task(
                client,
                task["task_id"],
                queue="format-jobs",
                worker_id="w",
                lease_generation=task["lease_generation"],
                headers=worker,
                emit_event={
                    "event_type": "formatted",
                    "summary": {"rows": 12},
                    "artifacts": [{"storage": "s3", "uri": "s3://news/batch"}],
                },
            )
            assert await app.state.delivery_dispatcher.dispatch_once() == 1
            downstream = (await client.get(f"/api/v1/events/{child['event_id']}/deliveries")).json()
            leaf = downstream["deliveries"][0]["target_task_id"]

            await dialog.get_by_role("tab", name="Trace", exact=True).click()
            await expect(dialog.get_by_role("link", name=leaf)).to_be_visible()
            await dialog.get_by_role("link", name=child["event_id"]).click()
            await expect(
                dialog.locator(".cm-content").get_by_text("12", exact=True)
            ).to_be_visible()
            await dialog.get_by_role("tab", name="Artifacts").click()
            await expect(dialog.get_by_text("s3://news/batch", exact=False)).to_be_visible()

            await dialog.get_by_role("tab", name="Trace", exact=True).click()
            await dialog.get_by_role("link", name=leaf).click()
            await expect(dialog.get_by_role("heading", name="Task Details")).to_be_visible()
            await dialog.get_by_role("tab", name="Trace", exact=True).click()
            await expect(dialog.get_by_role("link", name=root["event_id"])).to_be_visible()
            step = dialog.get_by_role("listitem").filter(
                has=page.get_by_text("indexer / index", exact=True)
            )
            rerun_url = f"/api/v1/events/{child['event_id']}/deliveries/indexer/index/rerun"
            async with page.expect_response(lambda r: r.url.endswith(rerun_url)) as rerun:
                await step.last.get_by_role("button", name="Rerun step").click()
            rerun_result = await (await rerun.value).json()
            await expect(
                dialog.get_by_role("link", name=rerun_result["target_task_id"])
            ).to_be_visible()
            trace = (await client.get(f"/api/v1/traces/{root['trace_id']}")).json()
            assert len(trace["events"]) == 2
            assert len(trace["tasks"]) == 3
            assert [
                d["event_id"] for d in trace["dispatches"] if d["dispatch_kind"] == "rerun"
            ] == [child["event_id"]]
            await browser.close()
