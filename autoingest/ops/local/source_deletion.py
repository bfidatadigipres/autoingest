from hashlib import md5
import os
import time
import shutil
import datetime
from pathlib import Path
from dagster import op, OpExecutionContext, Output
from ...resources import utils

JSON_PATH = os.path.join(os.environ.get("LOG_PATH", ""), "black_pearl/")
COMP_PATH = os.path.join(JSON_PATH, 'completed/')

@op(required_resource_keys={"workflow_db"}, config_schema={"file_path": str})
def check_and_delete_source(context: OpExecutionContext) -> Output:
    tic = time.perf_counter()
    file_path_str = context.op_config["file_path"]
    file_name = Path(file_path_str).name

    db = context.resources.workflow_db
    with db.get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, file_status, file_path, bp_job_id, proxy_video_path, "
                "proxy_image_path, proxy_thumb_path, cid_media_priref, checksum_md5, "
                "checksum_date, mime_type, source "
                "FROM app.file_catalogue WHERE file_name = %s "
                "ORDER BY created_at ASC LIMIT 1",
                (file_name,),
            )
            row = cur.fetchone()

    if not row:
        context.log.error(f"File {file_name} not found in catalogue")
        return Output(None, metadata={"duration_sec": round(time.perf_counter() - tic, 3)})

    file_id = row[0]
    file_status = row[1] or ""
    bp_job_id = row[3] or ""
    proxy_video_path = row[4] or ""
    proxy_image_path = row[5] or ""
    proxy_thumb_path = row[6] or ""
    media_priref = row[7] or ""
    checksum_md5 = row[8] or ""
    checksum_date = row[9] or ""
    mime_type = row[10] or ""
    source = row[11] or ""

    if file_status == "deleting_source":
        context.log.info(f"File {file_name} is already being cleaned up. Skipping.")
        return Output(None, metadata={
            "duration_sec": round(time.perf_counter() - tic, 3),
            "preview": f"Already deleting source: {file_name}",
        })
    if file_status == "complete":
        context.log.info(f"File {file_name} is already complete. Skipping.")
        return Output(None, metadata={
            "duration_sec": round(time.perf_counter() - tic, 3),
            "preview": f"Already complete: {file_name}",
        })
    if file_status != "encoding_complete":
        context.log.warning(
            f"File {file_name} has status '{file_status}' — expected 'encoding_complete'. Skipping."
        )
        return Output(None, metadata={
            "duration_sec": round(time.perf_counter() - tic, 3),
            "preview": f"Skipped: status={file_status}",
        })

    _set_deleting_status(db, file_id)

    root = Path(str(row[2]).split("/autoingest/")[0])
    source_path = root / "autoingest" / "validation" / bp_job_id / file_name

    cid_update_time = ""
    if mime_type in ['video', 'image']:
        try:
            media_data = []
            if len(proxy_video_path) > 0:
                media_data.append(f"<access_rendition.mp4>{Path(proxy_video_path).name}</access_rendition.mp4>")
            if len(proxy_image_path) > 0:
                media_data.append(f"<access_rendition.largeimage>{Path(proxy_image_path).name}</access_rendition.largeimage>")
            if len(proxy_thumb_path) > 0:
                media_data.append(f"<access_rendition.thumbnail>{Path(proxy_thumb_path).name}</access_rendition.thumbnail>")
            if checksum_md5 and checksum_date:
                media_data.append(f"<Checksum><checksum.value>{checksum_md5}</checksum.value><checksum.type>MD5</checksum.type>")
                media_data.append(f"<checksum.date>{checksum_date}</checksum.date><checksum.path>'{file_path_str}'</checksum.path></Checksum>")
            if media_data:
                media_data.append(f"<Edit><edit.name>datadigipres</edit.name><edit.date>{str(datetime.datetime.now())[:10]}</edit.date>")
                media_data.append(f"<edit.time>{str(datetime.datetime.now())[11:19]}</edit.time>")
                media_data.append("<edit.notes>Automated bulk checksum and proxy documentation.</edit.notes></Edit>")

            context.log.info(f"Data to be written to CID media record:\n{media_data}")
            if media_priref and media_data:
                cid_tic = time.perf_counter()
                success = utils.cid_media_append(media_priref, media_data, file_name)
                cid_toc = time.perf_counter()
                cid_update_time = round(cid_toc - cid_tic, 3)
                if not success:
                    context.log.error(f"Proxy file names failed to write to Media priref {media_priref}")
                    _rollback_deleting_status(db, file_id)
                    duration_sec = round(time.perf_counter() - tic, 3)
                    return Output(None, metadata={"duration_sec": duration_sec, "preview": f"CID update failed for file {file_id}"})
                context.log.info(f"Proxy filenames updated to CID Media record: {media_priref}")
            else:
                cid_update_time = 0.0
                context.log.info(f"Skipping CID update — no media priref or proxy data for {file_name}")

            has_proxy = bool(proxy_video_path or proxy_image_path or proxy_thumb_path)
            context.log.info(f"Has proxy bool: {has_proxy}")
            db.update_file_status(file_id, proxy_created=has_proxy)
            if not has_proxy and source in ['Netflix', 'Disney', 'Amazon']:
                context.log.info(f"Source is {source} — no proxy created (expected)")

        except Exception:
            _rollback_deleting_status(db, file_id)
            context.log.error(f"CID media record update failed for {file_name}")
            raise

    try:
        all_complete = db.check_all_stages_complete(file_id)

        if not all_complete:
            context.log.info(f"File {file_id}: not all stages complete yet, skipping deletion")
            duration_sec = round(time.perf_counter() - tic, 3)
            return Output(None, metadata={"duration_sec": duration_sec, "preview": f"Cleanup pending: file {file_id}"})

        del_time = 0.0
        if source_path.exists():
            context.log.info(f"All stages complete. Deleting source: {source_path}")
            del_tic = time.perf_counter()
            source_path.unlink()
            del_toc = time.perf_counter()
            del_time = round(del_toc - del_tic, 3)
            context.log.info(f"Deleted. Updating status to 'complete'.")
            db.update_file_status(file_id, file_status="complete", source_deletion=True, error_message=None)
        else:
            context.log.warning(f"Source file not found: {source_path}")
            db.update_file_status(file_id, file_status="complete", source_deletion=False, error_message="Source file not found for deletion")

        bp_folder_path = source_path.parent
        bp_folder = os.path.basename(str(bp_folder_path))
        if bp_folder_path.exists():
            try:
                next(bp_folder_path.iterdir())
            except StopIteration:
                try:
                    bp_folder_path.rmdir()
                    context.log.info(f"Removed empty BP job folder: {bp_folder_path}")
                    json_file = os.path.join(JSON_PATH, f"{bp_folder}.json")
                    context.log.info(f"Attempting to move JSON to completed path: {json_file}")
                    if os.path.isfile(json_file):
                        os.chmod(json_file, 0o777)
                        shutil.move(json_file, COMP_PATH)
                except OSError as exc:
                    context.log.warning(f"Could not remove BP job folder: {bp_folder} — {exc}")
    except Exception:
        _rollback_deleting_status(db, file_id)
        context.log.error(f"Cleanup failed for {file_name}")
        raise

    duration_sec = round(time.perf_counter() - tic, 3)

    metadata = {
        "duration_sec": duration_sec,
        "file_id": file_id,
        "cid_update_time_sec": cid_update_time,
        "delete_time_sec": del_time,
        "preview": f"File {file_id} cleanup in {duration_sec}s (CID: {cid_update_time}s, delete: {del_time}s)",
    }

    try:
        db.record_pipeline_event(
            run_id=context.run_id,
            job_name=context.job_name,
            op_name="check_and_delete_source",
            event_type="op_completed",
            status="success",
            metadata=metadata,
        )
    except Exception as exc:
        context.log.warning(f"Failed to record pipeline event for {file_name}: {exc}")

    return Output(None, metadata={
        "duration_sec": duration_sec,
        "cid_update_time_sec": cid_update_time,
        "delete_time_sec": del_time,
        "preview": f"File {file_id} cleaned in {duration_sec}s",
    })


def _set_deleting_status(db, file_id: int) -> None:
    with db.get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE app.file_catalogue SET file_status = 'deleting_source', "
                "error_message = NULL, updated_at = NOW() WHERE id = %s",
                (file_id,),
            )


def _rollback_deleting_status(db, file_id: int) -> None:
    with db.get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE app.file_catalogue SET file_status = 'encoding_complete', "
                "updated_at = NOW() WHERE id = %s",
                (file_id,),
            )
