use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use std::fs::{File, create_dir_all};
use std::io::Write;
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<(), ()> {
    dotenvy::dotenv().ok();
    let env_map = dotenvy::vars().collect::<std::collections::HashMap<_, _>>();

    let default_request_file_separator = ";".to_string();
    let request_file_separator = env_map
        .get("REQUEST_FILE_SEPARATOR")
        .unwrap_or(&default_request_file_separator);

    if request_file_separator == "" {
        panic!("Err: REQUEST_FILE_SEPARATOR cannot be empty");
    }
    if request_file_separator == "*" {
        panic!("Err: REQUEST_FILE_SEPARATOR cannot be '*'");
    }

    let default_out_dir = "./out".to_string();
    let out_dir = env_map.get("OUT_DIR").unwrap_or(&default_out_dir);
    let out_path = PathBuf::from(out_dir);
    create_dir_all(&out_path).expect("Failed to create output directory");

    let default_server_url = "127.0.0.1:9999".to_string();
    let server_url = env_map.get("SERVER_URL").unwrap_or(&default_server_url);
    let mut stream = TcpStream::connect(server_url)
        .await
        .expect("Failed to connect");

    send_file_request_to_server(&mut stream, &out_path, request_file_separator).await;
    save_folder_from_server(&mut stream, &out_path).await;

    return Ok(());
}

fn scan_folder(top_dir: &PathBuf, dir: &PathBuf) -> Vec<String> {
    println!("Scanning folder {}", dir.to_string_lossy());
    let mut file_names = Vec::new();
    let entries = std::fs::read_dir(dir).expect("Failed to read directory");
    for entry in entries {
        let entry = entry.expect("Failed to read directory entry");
        if entry.file_type().is_ok() && entry.file_type().unwrap().is_dir() {
            let path = entry.path();
            let mut nested_file_names = scan_folder(top_dir, &path);
            file_names.append(&mut nested_file_names);
        }
        let relative_path = entry
            .path()
            .strip_prefix(top_dir)
            .unwrap()
            .to_path_buf()
            .to_str()
            .unwrap()
            .to_string();
        file_names.push(relative_path);
    }
    if top_dir == dir {
        println!("{} local files found", file_names.len());
    }
    return file_names;
}

async fn send_file_request_to_server(
    stream: &mut TcpStream,
    out_dir: &PathBuf,
    request_file_separator: &str,
) {
    let file_names = scan_folder(out_dir, out_dir);
    let mut file_list = "*".to_string();
    if !file_names.is_empty() {
        file_list = request_file_separator.to_string() + &file_names.join(&request_file_separator);
    }

    let list_string_size = file_list.as_bytes().len() as u64;
    let size_buffer = list_string_size.to_be_bytes().to_vec();
    stream
        .write_all(&size_buffer)
        .await
        .expect("Failed to send file list string size to server");

    println!("Sending request to server with list: '{}'", file_list);
    stream
        .write_all(file_list.as_bytes())
        .await
        .expect("Failed to send file list string to server");
}

async fn get_file_path_from_server(stream: &mut TcpStream) -> String {
    let mut file_size_buffer = [0; 8];
    let bytes_read = stream
        .read(&mut file_size_buffer)
        .await
        .expect("Failed to read data from server");
    if bytes_read == 0 {
        return "".to_string();
    }
    if bytes_read != 8 {
        panic!("Err: Server did not send file name size correctly");
    }

    let file_name_size = u64::from_be_bytes(file_size_buffer[..8].try_into().unwrap());
    println!("File name size: {}", file_name_size);

    if file_name_size > 1024 {
        panic!("Err: Server sent file name size larger than buffer size");
    }

    let mut buffer = [0; 1024];
    let mut bytes_remaining = file_name_size as i64;
    let mut file_name_bytes = Vec::new();
    loop {
        let bytes_to_read = if bytes_remaining < buffer.len() as i64 {
            bytes_remaining as usize
        } else {
            buffer.len()
        };
        stream
            .read_exact(&mut buffer[..bytes_to_read])
            .await
            .expect("Failed to read data from server");
        if bytes_to_read == 0 {
            panic!("Err: Server did not send file name");
        }
        file_name_bytes.extend_from_slice(&buffer[..bytes_to_read]);
        bytes_remaining -= bytes_to_read as i64;
        if bytes_remaining == 0 {
            break;
        }
        if bytes_remaining < 0 {
            panic!("Err: Server sent more data than expected for file name");
        }
    }
    let file_name = String::from_utf8_lossy(&file_name_bytes).to_string();
    let file_path = PathBuf::from(file_name);
    return file_path.to_string_lossy().to_string();
}

async fn save_file_from_server(stream: &mut TcpStream, out_dir: &str, file_path: &PathBuf) {
    println!("Receiving file {} from server", file_path.to_string_lossy());
    // Read chunk amount
    let mut buffer = [0; 8];
    let bytes_read = stream
        .read(&mut buffer)
        .await
        .expect("Failed to read data from server");
    if bytes_read < 8 {
        panic!("Err: Server did not send chunk amount");
    }
    let file_size = u64::from_be_bytes(buffer[..8].try_into().unwrap());

    println!("Total file size: {}", file_size);

    // Receive and save file from server
    let out_path = PathBuf::from(out_dir).join(file_path);
    println!("Saving file to {}", out_path.to_string_lossy());
    let parent_dir = out_path.parent().unwrap();
    create_dir_all(parent_dir).expect("Failed to create output directory");
    let mut out_file = File::create(&out_path).expect("Failed to create file");
    let mut chunk = [0; 1024];
    let mut chunks_read: u64 = 0;
    let mut bytes_remaining = file_size;

    loop {
        let bytes_to_read = if bytes_remaining < chunk.len() as u64 {
            bytes_remaining as usize
        } else {
            chunk.len()
        };
        stream
            .read_exact(&mut chunk[..bytes_to_read])
            .await
            .expect("Failed to read data from server");
        if bytes_to_read == 0 {
            break;
        }
        // total_bytes_read += bytes_read as u64;
        out_file
            .write_all(&chunk[..bytes_to_read])
            .expect("Failed to write data to file");
        chunks_read += 1;
        bytes_remaining -= bytes_to_read as u64;
        if bytes_remaining == 0 {
            break;
        }
    }
    println!(
        "File {} saved successfully with {} chunks, total size {} bytes",
        out_path.to_string_lossy(),
        chunks_read,
        file_size
    );
}

async fn save_folder_from_server(stream: &mut TcpStream, out_dir: &PathBuf) {
    loop {
        let file_path = get_file_path_from_server(stream).await;
        if file_path.is_empty() {
            break;
        }
        println!("Received file path from server: '{}'", file_path);
        save_file_from_server(stream, out_dir.to_str().unwrap(), &PathBuf::from(file_path)).await;
    }

    println!("Folder {} synced successfully", out_dir.to_string_lossy());
}
