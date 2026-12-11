"""Helper: convert a (possibly nested) dict into an XML string. Pure Python."""
import xml.etree.ElementTree as ET


def _build(parent, key, value):
    node = ET.SubElement(parent, key)
    if isinstance(value, dict):
        for k, v in value.items():
            _build(node, k, v)
    else:
        node.text = "" if value is None else str(value)


def dict_to_xml(root_name, data):
    """{'header': {...}, 'policy': {...}} -> <root_name><header>...</header>...</root_name>"""
    root = ET.Element(root_name)
    for k, v in data.items():
        _build(root, k, v)
    return ET.tostring(root, encoding="unicode")
