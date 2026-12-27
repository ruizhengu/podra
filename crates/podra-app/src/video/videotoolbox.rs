#[cfg(not(target_os = "macos"))]
use podra_core::PodraError;

/// Hardware-decoded BGRA8 pixel buffer produced by [`VideoToolboxDecoder`].
#[derive(Debug, Clone)]
pub struct DecodedBgraFrame {
    pub width: u32,
    pub height: u32,
    /// Tightly packed `width * height * 4` BGRA8 bytes ready for `gpui::RenderImage`.
    pub bgra: Vec<u8>,
}

#[cfg(target_os = "macos")]
mod macos {
    use std::ffi::c_void;
    use std::ptr;

    use podra_core::PodraError;

    use crate::video::h264::{
        NALU_TYPE_IDR, NALU_TYPE_PPS, NALU_TYPE_SPS, nalu_type, nalus_to_avcc, split_annex_b_nalus,
    };
    use crate::video::videotoolbox::DecodedBgraFrame;

    type OSStatus = i32;
    type CFIndex = isize;
    type CFAllocatorRef = *const c_void;
    type CFTypeRef = *const c_void;
    type CFStringRef = *const c_void;
    type CFDictionaryRef = *const c_void;
    type CFNumberRef = *const c_void;
    type CMFormatDescriptionRef = *const c_void;
    type CMBlockBufferRef = *const c_void;
    type CMSampleBufferRef = *const c_void;
    type CVImageBufferRef = *const c_void;
    type CVPixelBufferRef = *const c_void;
    type VTDecompressionSessionRef = *mut c_void;

    const K_CF_NUMBER_SINT32_TYPE: CFIndex = 3;
    const K_CV_PIXEL_FORMAT_TYPE_32BGRA: i32 = 0x4247_5241; // 'BGRA'
    const K_CV_PIXEL_BUFFER_LOCK_READ_ONLY: u64 = 1;

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct CMTime {
        value: i64,
        timescale: i32,
        flags: u32,
        epoch: i64,
    }

    type VTDecompressionOutputCallback = unsafe extern "C" fn(
        decompression_output_ref_con: *mut c_void,
        source_frame_ref_con: *mut c_void,
        status: OSStatus,
        info_flags: u32,
        image_buffer: CVImageBufferRef,
        presentation_time_stamp: CMTime,
        presentation_duration: CMTime,
    );

    #[repr(C)]
    struct VTDecompressionOutputCallbackRecord {
        decompression_output_callback: VTDecompressionOutputCallback,
        decompression_output_ref_con: *mut c_void,
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    unsafe extern "C" {
        static kCFAllocatorDefault: CFAllocatorRef;
        static kCFAllocatorNull: CFAllocatorRef;
        static kCFTypeDictionaryKeyCallBacks: c_void;
        static kCFTypeDictionaryValueCallBacks: c_void;

        fn CFRelease(cf: CFTypeRef);
        fn CFNumberCreate(
            allocator: CFAllocatorRef,
            the_type: CFIndex,
            value_ptr: *const c_void,
        ) -> CFNumberRef;
        fn CFDictionaryCreate(
            allocator: CFAllocatorRef,
            keys: *const *const c_void,
            values: *const *const c_void,
            num_values: CFIndex,
            key_callbacks: *const c_void,
            value_callbacks: *const c_void,
        ) -> CFDictionaryRef;
    }

    #[link(name = "CoreVideo", kind = "framework")]
    unsafe extern "C" {
        static kCVPixelBufferPixelFormatTypeKey: CFStringRef;

        fn CVPixelBufferLockBaseAddress(
            pixel_buffer: CVPixelBufferRef,
            lock_flags: u64,
        ) -> OSStatus;
        fn CVPixelBufferUnlockBaseAddress(
            pixel_buffer: CVPixelBufferRef,
            unlock_flags: u64,
        ) -> OSStatus;
        fn CVPixelBufferGetBaseAddress(pixel_buffer: CVPixelBufferRef) -> *const u8;
        fn CVPixelBufferGetWidth(pixel_buffer: CVPixelBufferRef) -> usize;
        fn CVPixelBufferGetHeight(pixel_buffer: CVPixelBufferRef) -> usize;
        fn CVPixelBufferGetBytesPerRow(pixel_buffer: CVPixelBufferRef) -> usize;
    }

    #[link(name = "CoreMedia", kind = "framework")]
    unsafe extern "C" {
        fn CMVideoFormatDescriptionCreateFromH264ParameterSets(
            allocator: CFAllocatorRef,
            parameter_set_count: usize,
            parameter_set_pointers: *const *const u8,
            parameter_set_sizes: *const usize,
            nal_unit_header_length: i32,
            format_description_out: *mut CMFormatDescriptionRef,
        ) -> OSStatus;

        fn CMBlockBufferCreateWithMemoryBlock(
            structure_allocator: CFAllocatorRef,
            memory_block: *mut c_void,
            block_length: usize,
            block_allocator: CFAllocatorRef,
            custom_block_source: *const c_void,
            offset_to_data: usize,
            data_length: usize,
            flags: u32,
            block_buffer_out: *mut CMBlockBufferRef,
        ) -> OSStatus;

        fn CMSampleBufferCreateReady(
            allocator: CFAllocatorRef,
            data_buffer: CMBlockBufferRef,
            format_description: CMFormatDescriptionRef,
            num_samples: CFIndex,
            num_sample_timing_entries: CFIndex,
            sample_timing_array: *const c_void,
            num_sample_size_entries: CFIndex,
            sample_size_array: *const usize,
            sample_buffer_out: *mut CMSampleBufferRef,
        ) -> OSStatus;
    }

    #[link(name = "VideoToolbox", kind = "framework")]
    unsafe extern "C" {
        fn VTDecompressionSessionCreate(
            allocator: CFAllocatorRef,
            video_format_description: CMFormatDescriptionRef,
            video_decoder_specification: CFDictionaryRef,
            destination_image_buffer_attributes: CFDictionaryRef,
            output_callback: *const VTDecompressionOutputCallbackRecord,
            decompression_session_out: *mut VTDecompressionSessionRef,
        ) -> OSStatus;

        fn VTDecompressionSessionDecodeFrame(
            session: VTDecompressionSessionRef,
            sample_buffer: CMSampleBufferRef,
            decode_flags: u32,
            source_frame_ref_con: *mut c_void,
            info_flags_out: *mut u32,
        ) -> OSStatus;

        fn VTDecompressionSessionInvalidate(session: VTDecompressionSessionRef);
    }

    struct DecodeOutputSlot {
        frame: Option<DecodedBgraFrame>,
        error: Option<OSStatus>,
    }

    unsafe extern "C" fn vt_output_callback(
        decompression_output_ref_con: *mut c_void,
        _source_frame_ref_con: *mut c_void,
        status: OSStatus,
        _info_flags: u32,
        image_buffer: CVImageBufferRef,
        _presentation_time_stamp: CMTime,
        _presentation_duration: CMTime,
    ) {
        if decompression_output_ref_con.is_null() {
            return;
        }
        // SAFETY: `decompression_output_ref_con` points to the heap-stable `Box<DecodeOutputSlot>`
        // owned by `VideoToolboxDecoder`. `teardown_session()` invalidates and releases the
        // `VTDecompressionSession` before `output_slot` is dropped, so this pointer is always valid
        // for the full lifetime of the session.
        let slot = unsafe { &mut *decompression_output_ref_con.cast::<DecodeOutputSlot>() };
        if status != 0 || image_buffer.is_null() {
            slot.error = Some(status);
            return;
        }

        // SAFETY: `image_buffer` is a valid `CVPixelBufferRef` owned by VideoToolbox for the
        // duration of this callback; we lock read-only, copy tightly packed BGRA rows, and unlock.
        unsafe {
            if CVPixelBufferLockBaseAddress(image_buffer, K_CV_PIXEL_BUFFER_LOCK_READ_ONLY) != 0 {
                return;
            }
            let base = CVPixelBufferGetBaseAddress(image_buffer);
            let width = CVPixelBufferGetWidth(image_buffer);
            let height = CVPixelBufferGetHeight(image_buffer);
            let bytes_per_row = CVPixelBufferGetBytesPerRow(image_buffer);
            let tight_row_bytes = width.saturating_mul(4);

            if !base.is_null()
                && width > 0
                && height > 0
                && bytes_per_row >= tight_row_bytes
                && let (Ok(w32), Ok(h32)) = (u32::try_from(width), u32::try_from(height))
            {
                let mut bgra = Vec::with_capacity(tight_row_bytes.saturating_mul(height));
                if bytes_per_row == tight_row_bytes {
                    let slice = std::slice::from_raw_parts(base, tight_row_bytes * height);
                    bgra.extend_from_slice(slice);
                } else {
                    for row in 0..height {
                        let row_ptr = base.add(row * bytes_per_row);
                        let slice = std::slice::from_raw_parts(row_ptr, tight_row_bytes);
                        bgra.extend_from_slice(slice);
                    }
                }
                slot.frame = Some(DecodedBgraFrame {
                    width: w32,
                    height: h32,
                    bgra,
                });
            }
            let _ = CVPixelBufferUnlockBaseAddress(image_buffer, K_CV_PIXEL_BUFFER_LOCK_READ_ONLY);
        }
    }

    /// Hardware-accelerated macOS H.264 decoder powered by Apple VideoToolbox.
    ///
    /// Thread-confined (intentionally `!Send`/`!Sync`): create and drive it on one dedicated
    /// decoder OS thread per stream.
    pub struct VideoToolboxDecoder {
        sps: Option<Vec<u8>>,
        pps: Option<Vec<u8>>,
        format_desc: CMFormatDescriptionRef,
        session: VTDecompressionSessionRef,
        output_slot: Box<DecodeOutputSlot>,
        awaiting_idr: bool,
    }

    impl Default for VideoToolboxDecoder {
        fn default() -> Self {
            Self::new()
        }
    }

    impl VideoToolboxDecoder {
        #[must_use]
        pub fn new() -> Self {
            Self {
                sps: None,
                pps: None,
                format_desc: ptr::null(),
                session: ptr::null_mut(),
                output_slot: Box::new(DecodeOutputSlot {
                    frame: None,
                    error: None,
                }),
                awaiting_idr: true,
            }
        }

        fn teardown_session(&mut self) {
            // SAFETY: pointers are either null or owned CF/VT objects created by this decoder.
            unsafe {
                if !self.session.is_null() {
                    VTDecompressionSessionInvalidate(self.session);
                    CFRelease(self.session.cast::<c_void>());
                    self.session = ptr::null_mut();
                }
                if !self.format_desc.is_null() {
                    CFRelease(self.format_desc);
                    self.format_desc = ptr::null();
                }
            }
            self.awaiting_idr = true;
        }

        fn ensure_session(&mut self) -> Result<(), PodraError> {
            if !self.session.is_null() && !self.format_desc.is_null() {
                return Ok(());
            }
            let (Some(sps), Some(pps)) = (self.sps.as_ref(), self.pps.as_ref()) else {
                return Ok(());
            };

            let param_ptrs = [sps.as_ptr(), pps.as_ptr()];
            let param_sizes = [sps.len(), pps.len()];
            let mut format_desc: CMFormatDescriptionRef = ptr::null();

            // SAFETY: valid slice pointers & lengths for H.264 SPS/PPS parameter sets.
            let fmt_status = unsafe {
                CMVideoFormatDescriptionCreateFromH264ParameterSets(
                    kCFAllocatorDefault,
                    2,
                    param_ptrs.as_ptr(),
                    param_sizes.as_ptr(),
                    4,
                    &raw mut format_desc,
                )
            };
            if fmt_status != 0 || format_desc.is_null() {
                return Err(PodraError::Transport {
                    message: format!(
                        "VideoToolbox CMVideoFormatDescriptionCreateFromH264ParameterSets failed (OSStatus {fmt_status})"
                    ),
                });
            }

            let pixel_format = K_CV_PIXEL_FORMAT_TYPE_32BGRA;
            let slot_ptr: *mut c_void = (&raw mut *self.output_slot).cast::<c_void>();
            // SAFETY: creates a temporary CFNumber + CFDictionary requesting 32BGRA output,
            // null-checked before use and released immediately after `VTDecompressionSessionCreate`.
            let (session, vt_status) = unsafe {
                let pf_num = CFNumberCreate(
                    kCFAllocatorDefault,
                    K_CF_NUMBER_SINT32_TYPE,
                    (&raw const pixel_format).cast::<c_void>(),
                );
                if pf_num.is_null() {
                    CFRelease(format_desc);
                    return Err(PodraError::Transport {
                        message: "CFNumberCreate returned null for BGRA pixel format".to_owned(),
                    });
                }
                let keys = [kCVPixelBufferPixelFormatTypeKey];
                let vals = [pf_num];
                let attrs = CFDictionaryCreate(
                    kCFAllocatorDefault,
                    keys.as_ptr(),
                    vals.as_ptr(),
                    1,
                    &raw const kCFTypeDictionaryKeyCallBacks,
                    &raw const kCFTypeDictionaryValueCallBacks,
                );
                let cb = VTDecompressionOutputCallbackRecord {
                    decompression_output_callback: vt_output_callback,
                    decompression_output_ref_con: slot_ptr,
                };
                let mut session_out: VTDecompressionSessionRef = ptr::null_mut();
                let status = VTDecompressionSessionCreate(
                    kCFAllocatorDefault,
                    format_desc,
                    ptr::null(),
                    attrs,
                    &raw const cb,
                    &raw mut session_out,
                );
                if !attrs.is_null() {
                    CFRelease(attrs);
                }
                CFRelease(pf_num);
                (session_out, status)
            };

            if vt_status != 0 || session.is_null() {
                // SAFETY: `format_desc` was created above and must be released on failure.
                unsafe { CFRelease(format_desc) };
                return Err(PodraError::Transport {
                    message: format!(
                        "VideoToolbox VTDecompressionSessionCreate failed (OSStatus {vt_status})"
                    ),
                });
            }

            self.format_desc = format_desc;
            self.session = session;
            self.awaiting_idr = true;
            Ok(())
        }

        /// Feeds one Annex-B H.264 packet (config or video frame) to VideoToolbox and returns the
        /// hardware-decoded BGRA8 frame when available.
        pub fn decode_annex_b(
            &mut self,
            packet: &[u8],
            is_config: bool,
        ) -> Result<Option<DecodedBgraFrame>, PodraError> {
            let nalus = split_annex_b_nalus(packet);
            if nalus.is_empty() {
                return Ok(None);
            }

            let mut params_changed = false;
            let mut slice_nalus: Vec<&[u8]> = Vec::with_capacity(nalus.len());
            let mut has_idr = false;

            for nalu in nalus {
                match nalu_type(nalu) {
                    Some(NALU_TYPE_SPS) => {
                        if self.sps.as_deref() != Some(nalu) {
                            self.sps = Some(nalu.to_vec());
                            params_changed = true;
                        }
                    }
                    Some(NALU_TYPE_PPS) => {
                        if self.pps.as_deref() != Some(nalu) {
                            self.pps = Some(nalu.to_vec());
                            params_changed = true;
                        }
                    }
                    Some(NALU_TYPE_IDR) => {
                        has_idr = true;
                        slice_nalus.push(nalu);
                    }
                    Some(_) => {
                        slice_nalus.push(nalu);
                    }
                    None => {}
                }
            }

            if params_changed {
                self.teardown_session();
                self.ensure_session()?;
            }

            if is_config || slice_nalus.is_empty() {
                return Ok(None);
            }

            if self.session.is_null() {
                self.ensure_session()?;
                if self.session.is_null() {
                    return Ok(None);
                }
            }

            if self.awaiting_idr && !has_idr {
                return Ok(None);
            }

            let mut avcc = nalus_to_avcc(&slice_nalus);
            if avcc.is_empty() {
                return Ok(None);
            }

            self.output_slot.frame = None;
            self.output_slot.error = None;

            // SAFETY: `avcc` stays alive and unmodified across the synchronous
            // `VTDecompressionSessionDecodeFrame` call (`kCFAllocatorNull` does not free it),
            // and both `block_buf` and `sample_buf` are released before returning.
            let decode_status = unsafe {
                let mut block_buf: CMBlockBufferRef = ptr::null();
                let bb_status = CMBlockBufferCreateWithMemoryBlock(
                    kCFAllocatorDefault,
                    avcc.as_mut_ptr().cast::<c_void>(),
                    avcc.len(),
                    kCFAllocatorNull,
                    ptr::null(),
                    0,
                    avcc.len(),
                    0,
                    &raw mut block_buf,
                );
                if bb_status != 0 || block_buf.is_null() {
                    return Err(PodraError::Transport {
                        message: format!(
                            "CMBlockBufferCreateWithMemoryBlock failed (OSStatus {bb_status})"
                        ),
                    });
                }

                let sample_sizes = [avcc.len()];
                let mut sample_buf: CMSampleBufferRef = ptr::null();
                let sb_status = CMSampleBufferCreateReady(
                    kCFAllocatorDefault,
                    block_buf,
                    self.format_desc,
                    1,
                    0,
                    ptr::null(),
                    1,
                    sample_sizes.as_ptr(),
                    &raw mut sample_buf,
                );
                if sb_status != 0 || sample_buf.is_null() {
                    CFRelease(block_buf);
                    return Err(PodraError::Transport {
                        message: format!("CMSampleBufferCreateReady failed (OSStatus {sb_status})"),
                    });
                }

                let mut info_flags: u32 = 0;
                let status = VTDecompressionSessionDecodeFrame(
                    self.session,
                    sample_buf,
                    0, // Synchronous decode: callback finishes before returning.
                    ptr::null_mut(),
                    &raw mut info_flags,
                );

                CFRelease(sample_buf);
                CFRelease(block_buf);
                status
            };

            if decode_status != 0 {
                // Tear down the session so transient invalidations (e.g., sleep/wake
                // `kVTInvalidSessionErr`) recreate cleanly on the next IDR frame.
                self.teardown_session();
                return Err(PodraError::Transport {
                    message: format!(
                        "VTDecompressionSessionDecodeFrame failed (OSStatus {decode_status})"
                    ),
                });
            }
            if let Some(cb_err) = self.output_slot.error.take() {
                self.teardown_session();
                return Err(PodraError::Transport {
                    message: format!("VideoToolbox decode callback error (OSStatus {cb_err})"),
                });
            }
            let frame = self.output_slot.frame.take();
            if frame.is_some() {
                self.awaiting_idr = false;
            }
            Ok(frame)
        }
    }

    impl Drop for VideoToolboxDecoder {
        fn drop(&mut self) {
            self.teardown_session();
        }
    }
}

#[cfg(target_os = "macos")]
pub use macos::VideoToolboxDecoder;

#[cfg(not(target_os = "macos"))]
#[derive(Default)]
pub struct VideoToolboxDecoder;

#[cfg(not(target_os = "macos"))]
impl VideoToolboxDecoder {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    pub fn decode_annex_b(
        &mut self,
        _packet: &[u8],
        _is_config: bool,
    ) -> Result<Option<DecodedBgraFrame>, PodraError> {
        Err(PodraError::Transport {
            message: "VideoToolbox H.264 hardware decoding is only available on macOS".to_owned(),
        })
    }
}
