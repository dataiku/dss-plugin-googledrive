import pytest

from dku_googledrive.googledrive_utils import GoogleDriveUtils, GoogleDriveUtilsError


@pytest.mark.parametrize("path", ["/folder ", "/parent /child", "/two spaces  ", "/"])
def test_path_format_allows_drive_folder_names(path):
    GoogleDriveUtils.check_path_format(path)


def test_path_format_keeps_trailing_spaces_in_query():
    name = "client's files "
    GoogleDriveUtils.check_path_format("/" + name)
    query = GoogleDriveUtils.query_parents_in(["root"], name=name)
    assert query.endswith("name='client\\'s files '")


@pytest.mark.parametrize("element", [".", "..", "bad\nname", "a" * 1025])
def test_path_format_keeps_other_restrictions(element):
    with pytest.raises(GoogleDriveUtilsError):
        GoogleDriveUtils.check_path_format("/parent/" + element)
