import os
import socket
import time
import autoingest.resources.utils as utils
import autoingest.resources.proxy_utils as ut
from pathlib import Path
from dagster import op, OpExecutionContext, Output

MP4_POLICY = os.environ.get("MP4_POLICY")


@op(
    required_resource_keys={"workflow_db", "encoding_config"},
    tags={"dagster-celery/queue": "encoding"},
    config_schema={"file_path": str},
)
def encode_proxy_mp4(
    context: OpExecutionContext,
) -> Output:
    tic = time.perf_counter()
    file_path = context.op_config["file_path"]
    filename_stem = Path(file_path).stem
    filename = Path(file_path).name

    db = context.resources.workflow_db
    with db.get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, file_status, mime_type, source, ingest_month, "
                "bp_job_id, proxy_video_path "
                "FROM app.file_catalogue "
                "WHERE file_name = %s ORDER BY created_at ASC LIMIT 1",
                (filename,),
            )
            row = cur.fetchone()

    if not row:
        context.log.error(f"No DB record found for {filename}")
        return Output({
            "file_id": None,
            "file_path": file_path,
            "source": "",
            "mime_type": "",
            "proxy_video_path": "",
            "proxy_size": "",
        }, metadata={"duration_sec": round(time.perf_counter() - tic, 3)})

    file_id, file_status, mime_type, source, ingest_month, bp_job_id, existing_proxy = row

    if existing_proxy:
        context.log.info(
            f"File {filename} already has proxy_video_path set — "
            f"skipping encoding (status: {file_status})"
        )
        return Output({
            "file_id": file_id,
            "file_path": file_path,
            "source": source,
            "mime_type": mime_type,
            "proxy_video_path": existing_proxy,
            "proxy_size": "",
        }, metadata={"duration_sec": round(time.perf_counter() - tic, 3)})

    if file_status == "encoding":
        context.log.info(
            f"File {filename} is already being encoded by a concurrent run. Aborting."
        )
        return Output({
            "file_id": file_id,
            "file_path": file_path,
            "source": source,
            "mime_type": mime_type,
            "proxy_video_path": "",
            "proxy_size": "",
        }, metadata={"duration_sec": round(time.perf_counter() - tic, 3)})

    if file_status != "verified":
        context.log.info(
            f"File {filename} has status '{file_status}' — expected 'verified'. "
            "A concurrent run may have already processed this file. Aborting."
        )
        return Output({
            "file_id": file_id,
            "file_path": file_path,
            "source": source,
            "mime_type": mime_type,
            "proxy_video_path": "",
            "proxy_size": "",
        }, metadata={"duration_sec": round(time.perf_counter() - tic, 3)})

    root = file_path.split("/autoingest/")[0]
    source_path = os.path.join(root, f"autoingest/validation/{bp_job_id}/{filename}")
    if not os.path.exists(source_path):
        context.log.warning(
            f"Source file not found at validation path: {source_path}. "
            f"Original ingest path ({file_path}) may be stale — file has moved through the pipeline."
        )
        return Output({
            "file_id": file_id,
            "file_path": file_path,
            "source": source,
            "mime_type": mime_type,
            "proxy_video_path": "",
            "proxy_size": "",
        }, metadata={"duration_sec": round(time.perf_counter() - tic, 3)})

    file_path = str(source_path)

    _set_encoding_status(db, file_id)

    output_path = None
    jpeg_location = None

    try:
        context.log.info(f"Encoding proxy for {filename} ({mime_type}, source: {source})")

        if mime_type != "video":
            context.log.info("MIME type is not Video and cannot be transcoded...")
            cfg = context.resources.encoding_config
            output_dir = Path(cfg.proxy_output_path)
            if ingest_month:
                output_folder = str(output_dir / ingest_month)
            else:
                output_folder = str(output_dir)
            os.makedirs(output_folder, exist_ok=True)
            proxy_base = os.path.join(output_folder, filename_stem)
            db.update_file_status(file_id, file_status="encoding_complete")
            duration_sec = round(time.perf_counter() - tic, 3)
            return Output({
                "file_id": file_id,
                "file_path": file_path,
                "source": source,
                "mime_type": mime_type,
                "proxy_video_path": proxy_base,
                "proxy_size": "",
            }, metadata={"duration_sec": duration_sec, "preview": f"Skipped (non-video): {filename}"})

        if source.lower() in ["netflix", "amazon", "disney"]:
            context.log.info(f"Source is {source}... No transcode required.")
            db.update_file_status(file_id, file_status="encoding_complete")
            duration_sec = round(time.perf_counter() - tic, 3)
            return Output({
                "file_id": file_id,
                "file_path": file_path,
                "source": source,
                "mime_type": mime_type,
                "proxy_video_path": "",
                "proxy_size": "",
            }, metadata={"duration_sec": duration_sec, "preview": f"Skipped (non-BFI): {filename}"})

        cfg = context.resources.encoding_config
        output_dir = Path(cfg.proxy_output_path)
        path_check = str(output_dir).split("bfi")[0]
        if not os.path.ismount(path_check):
            context.log.error(
                f"Could not prove {output_dir} is mounted correctly. "
                "Code will exit here."
            )
            raise RuntimeError(
                f"Path {output_dir} does not appear to be mounted. "
                "Please clear folder and remount for this Celery Worker"
            )
        if not ingest_month:
            context.log.error(
                f"Ingest month not set for {filename} — verification has not populated the field. "
                "Cannot determine proxy output path."
            )
            raise RuntimeError(
                f"No ingest_month for {filename}. Re-run verification to populate the field, "
                "or run: ALTER TABLE app.file_catalogue RENAME COLUMN ingest_folder TO ingest_month"
            )

        output_folder = str(output_dir / f"{ingest_month}")
        if not os.path.exists(output_folder):
            os.makedirs(output_folder, exist_ok=True)
        output_path = os.path.join(output_folder, f"{filename_stem}.mp4")
        output_dir.mkdir(parents=True, exist_ok=True)
        if os.path.exists(output_path):
            confirm_finished = ut.check_mod_time(output_path)
            if confirm_finished:
                os.remove(output_path)

        worker = socket.gethostname()
        context.log.info(
            f"[{worker}] Encoding proxy MP4: {file_path} -> {output_path}"
        )

        height = ut.get_height(file_path)
        width = ut.get_width(file_path)
        if height == 0 or width == 0:
            context.log.warning(f"Height {height} or Width {width} failed to fetch. Exiting.")
            raise RuntimeError(f"Encoding failed - missing height and/or width - {width}:{height}")
        aspect = round(int(width) / int(height), 3)
        dar = ut.get_dar(file_path)
        par = ut.get_par(file_path)
        audio, stream_default, stream_count = ut.check_audio(file_path)
        duration, vs = ut.get_duration(file_path)
        mixed_dict = ut.check_for_mixed_audio(file_path)
        fl_fr = ut.check_for_fl_fr(file_path)
        twelve_channel, sixteen_channel = ut.check_for_multi_channel_audio(file_path)

        context.log.info(f"""
            Metadata extracted: {width}x{height}, DAR {dar}, PAR {par}, \
            Aspect {aspect}, Duration {duration}, VS {vs}, Audio: {audio} - Stream default {stream_default} \
            - Stream count {stream_count} - FL/FR {fl_fr} - Twelve channel {twelve_channel} - Sixteen channel {sixteen_channel}\
            Mixed audio dict: {mixed_dict}.
            """
        )

        map_video = ["-map", f"0:v:{vs}" if vs else "0:v:0"]
        map_audio = ut.build_audio_args(audio, stream_default, mixed_dict, fl_fr, twelve_channel, sixteen_channel)
        vf_args = ut.select_video_filter(height, width, aspect, dar, par)

        context.log.info(f"Audio command chosen: {map_audio}")
        context.log.info(f"Middle command chosen: {vf_args}")

        if not vf_args:
            context.log.error("Cannot build valid command — vf_args is empty")
            raise RuntimeError(f"FFmpeg command build failed for {file_path}: no video filter arguments could be determined")

        base = (
            ["ffmpeg", "-i", file_path]
            + map_video
            + ["-c:v", "libx264", "-crf", "28", "-pix_fmt", "yuv420p"]
        )
        output = ["-nostdin", "-y", str(output_path), "-f", "null", "-"]

        if audio is None:
            ffmpeg_cmd = base + vf_args + ["-movflags", "faststart"] + output
        else:
            ffmpeg_cmd = base + vf_args + map_audio + ["-movflags", "faststart"] + output

        if isinstance(ffmpeg_cmd, list):
            ffmpeg_call_neat = " ".join(ffmpeg_cmd)
            context.log.info(f"FFmpeg command: {ffmpeg_call_neat}")
        else:
            context.log.warning(f"FFmpeg command creation failed - not list: {type(ffmpeg_cmd)} {ffmpeg_cmd}")
            raise RuntimeError(f"FFmpeg build failed: {ffmpeg_cmd}")

        max_encode_attempts = 2
        proxy_size = 0
        source_size = os.path.getsize(file_path)

        for attempt in range(1, max_encode_attempts + 1):
            ffmpeg_tic = time.perf_counter()
            result = ut.call_ffmpeg_command(ffmpeg_cmd)
            ffmpeg_toc = time.perf_counter()
            ffmpeg_time = round(ffmpeg_toc - ffmpeg_tic, 3)
            transcode_mins = ffmpeg_time // 60
            context.log.info(f"FFmpeg encoding (attempt {attempt}) completed in: {transcode_mins} minutes")

            if result.returncode != 0 or not os.path.isfile(output_path):
                stderr_snippet = (result.stderr or "(none)")[-500:]
                context.log.error(f"FFmpeg exit code {result.returncode} - stderr: {stderr_snippet}")
                raise RuntimeError(
                    f"FFmpeg encoding failed for {file_path} (exit {result.returncode}). "
                    f"Command: {ffmpeg_call_neat}. Stderr: {stderr_snippet}"
                )

            os.chmod(output_path, 0o777)
            policy_check = utils.get_mediaconch(output_path, MP4_POLICY)
            if policy_check is not True:
                os.remove(output_path)
                context.log.error(f"Deleted proxy - Mediaconch MP4 policy failed against new proxy file: {output_path}")
                raise RuntimeError(f"FFmpeg encoding failed for {file_path}")

            moov_ok, moov_err = ut.validate_mp4_moov(output_path)
            if not moov_ok:
                context.log.warning(
                    f"MOOV atom missing on attempt {attempt} — {moov_err}. "
                    f"Deleting broken MP4 and retrying."
                )
                try:
                    os.remove(output_path)
                except OSError:
                    pass

                if attempt < max_encode_attempts:
                    context.log.info(f"Retrying FFmpeg encode for {filename} (attempt {attempt + 1})")
                    continue
                else:
                    error_msg = (
                        f"MPEG-TS file could not be encoded to MP4. "
                        f"MOOV atom missing after {max_encode_attempts} attempts — "
                        f"source file may be corrupted. "
                        f"Detail: {moov_err}"
                    )
                    context.log.error(error_msg)
                    db.update_file_status(file_id, error_message=error_msg)
                    output_path = None
                    raise RuntimeError(error_msg)

            proxy_size = os.path.getsize(output_path)
            compression_ratio = round(source_size / proxy_size, 2) if proxy_size > 0 else 0
            context.log.info(f"Proxy created: {output_path} ({proxy_size} bytes)")
            break

        jpeg_location = f"{os.path.splitext(output_path)[0]}.jpg"
        context.log.info(f"JPEG proxy for clean up to go here: {jpeg_location}")

        candidates = ut.adjust_seconds(duration, result.stderr if result.stderr else "")
        context.log.info(f"JPEG cut candidates: {candidates} - overall duration {duration}")
        success = ut.get_jpeg(candidates, output_path, jpeg_location)
        if not success:
            error_msg = (
                f"Unable to create JPEG from proxy video — "
                f"all {len(candidates)} candidate timestamps failed. "
                f"The frames may contain bad signal or corrupted data. "
                f"Proxy: {output_path}"
            )
            context.log.error(f"{error_msg}. Cannot proceed to image generation.")
            db.update_file_status(file_id, error_message=error_msg)
            output_path = None
            raise RuntimeError(error_msg)

        context.log.info("Updating Proxy Video data to dB")
        db.update_file_status(
            file_id,
            proxy_video_path=str(output_path).rsplit(".")[0],
            proxy_size=proxy_size,
            ffmpeg_command=ffmpeg_call_neat,
            encode_time_sec=ffmpeg_time,
            file_status="encoded",
            error_message=None,
        )

        toc = time.perf_counter()
        total_duration_sec = round(toc - tic, 3)

        metadata = {
            "duration_sec": total_duration_sec,
            "file_name": filename,
            "ffmpeg_time_sec": ffmpeg_time,
            "source_size": source_size,
            "proxy_size": proxy_size,
            "compression_ratio": compression_ratio,
            "height": height,
            "width": width,
            "dar": dar,
            "par": par,
            "aspect": aspect,
            "duration": duration,
            "audio": audio,
            "stream_count": stream_count,
            "ffmpeg_command": ffmpeg_call_neat,
            "preview": f"{filename} encoded in {transcode_mins}min ({source_size}→{proxy_size}B, {compression_ratio}x)",
        }

        try:
            db.record_pipeline_event(
                run_id=context.run_id,
                job_name=context.job_name,
                op_name="encode_proxy_mp4",
                event_type="op_completed",
                status="success",
                metadata=metadata,
            )
        except Exception as exc:
            context.log.warning(f"Failed to record pipeline event for {filename}: {exc}")

        return Output({
            "file_id": file_id,
            "file_path": file_path,
            "source": source,
            "mime_type": mime_type,
            "proxy_video_path": str(output_path),
            "proxy_size": proxy_size,
        }, metadata={
            "duration_sec": total_duration_sec,
            "ffmpeg_time_sec": ffmpeg_time,
            "proxy_size": proxy_size,
            "source_size": source_size,
            "compression_ratio": compression_ratio,
            "height": height,
            "width": width,
            "ffmpeg_command": ffmpeg_call_neat,
            "preview": f"{filename} encoded {transcode_mins}min, {source_size}→{proxy_size}B",
        })

    except Exception:
        _rollback_encoding_status(db, file_id)
        _cleanup_partial_files(output_path, jpeg_location, context)
        raise


def _set_encoding_status(db, file_id: int) -> None:
    with db.get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE app.file_catalogue SET file_status = 'encoding', "
                "error_message = NULL, updated_at = NOW() WHERE id = %s",
                (file_id,),
            )


def _rollback_encoding_status(db, file_id: int) -> None:
    with db.get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT proxy_video_path FROM app.file_catalogue WHERE id = %s",
                (file_id,),
            )
            row = cur.fetchone()
            if row and row[0]:
                return
            cur.execute(
                "UPDATE app.file_catalogue SET file_status = 'verified', "
                "updated_at = NOW() WHERE id = %s",
                (file_id,),
            )


def _cleanup_partial_files(
    output_path: str | None,
    jpeg_location: str | None,
    context: OpExecutionContext,
) -> None:
    for label, path in [("proxy", output_path), ("JPEG", jpeg_location)]:
        if path and os.path.exists(path):
            try:
                os.remove(path)
                context.log.info(f"Cleaned up partial {label}: {path}")
            except OSError as exc:
                context.log.warning(f"Could not clean up partial {label}: {path} — {exc}")
